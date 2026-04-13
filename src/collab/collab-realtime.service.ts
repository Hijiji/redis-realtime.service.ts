import { BadRequestException, Inject, Injectable } from '@nestjs/common';
import { Cron, CronExpression } from '@nestjs/schedule';
import IORedis from 'ioredis';
import { QUEUE_CONNECTION } from '../queue/queue.constants';

@Injectable()
export class CollabRealtimeService {
  // 현재 활성 협업방 목록(5분 스냅샷 대상)을 관리하는 Set 키
  private readonly collabActiveRoomsKey = 'collab:rooms:active';
  // 스냅샷은 재접속 복구용이므로 길게 보관
  private readonly collabSnapshotTtlSeconds = 60 * 60 * 24;
  // 실시간 상태는 훈련 중 임시 데이터라 비교적 짧게 보관
  private readonly collabStateTtlSeconds = 60 * 60 * 6;

  constructor(
    @Inject(QUEUE_CONNECTION)
    private readonly redis: IORedis,
  ) {}

  private collabStateKey(groupId: string) {
    // room의 최신 협업 상태(step/course/authoringPositions 등)
    return `collab:room:${groupId}:state`;
  }

  private collabVersionKey(groupId: string) {
    // 이벤트 순서 정합성을 위한 단조 증가 버전
    return `collab:room:${groupId}:version`;
  }

  private collabSnapshotKey(groupId: string) {
    // live state가 유실되었을 때 재동기화에 쓰는 복구 스냅샷
    return `collab:room:${groupId}:snapshot`;
  }

  async readState(groupId: string): Promise<Record<string, unknown> | null> {
    // Redis에는 문자열로 저장되므로 파싱 필요
    const raw = await this.redis.get(this.collabStateKey(groupId));
    if (!raw) {
      return null;
    }

    try {
      return JSON.parse(raw) as Record<string, unknown>;
    } catch {
      return null;
    }
  }

  async getVersion(groupId: string): Promise<number> {
    return Number((await this.redis.get(this.collabVersionKey(groupId))) || 0);
  }

  async nextVersion(groupId: string): Promise<number> {
    // INCR는 원자적 증가 연산이라 다중 인스턴스에서도 버전 충돌을 막음
    return Number(await this.redis.incr(this.collabVersionKey(groupId)));
  }

  async writeState(groupId: string, state: Record<string, unknown>) {
    // 협업 상태는 DB 대신 Redis에 저장해 초저지연으로 읽고 씀
    await this.redis.set(
      this.collabStateKey(groupId),
      JSON.stringify(state),
      'EX',
      this.collabStateTtlSeconds,
    );
    // 스냅샷 크론이 room을 조회할 수 있도록 active set에 등록
    await this.redis.sadd(this.collabActiveRoomsKey, groupId);
  }

  async patchState(groupId: string, patch: Record<string, unknown>) {
    // 부분 변경은 read -> merge -> write로 처리
    const current = (await this.readState(groupId)) || {};
    const next = {
      ...current,
      ...patch,
      updatedAt: new Date().toISOString(),
    };

    await this.writeState(groupId, next);
    return next;
  }

  async initRoomState(groupId: string, state: Record<string, unknown>) {
    // 협업 수락 시 room 상태를 ACTIVE로 초기화
    await this.writeState(groupId, {
      ...state,
      status: 'ACTIVE',
      updatedAt: new Date().toISOString(),
    });

    // 버전도 0으로 초기화해서 클라이언트 sync 기준점을 맞춤
    await this.redis.set(
      this.collabVersionKey(groupId),
      '0',
      'EX',
      this.collabStateTtlSeconds,
    );
  }

  async ensureRoomActive(groupId: string) {
    // 강제종료/만료된 room에 이벤트가 발행되는 것을 차단
    const state = await this.readState(groupId);
    if (!state || state.status !== 'ACTIVE') {
      throw new BadRequestException('Collaboration room is not active.');
    }

    return state;
  }

  async upsertAuthoringPosition(groupId: string, data: Record<string, unknown>) {
    // sapId/authoringId/objectId 등을 키로 최신 위치를 덮어씀
    const state = (await this.readState(groupId)) || {};
    const authoringPositions =
      ((state.authoringPositions as Record<string, unknown>) || {});
    const objectKey =
      (data.sapId as string) ||
      (data.authoringId as string) ||
      (data.objectId as string) ||
      (data.id as string);

    if (objectKey) {
      authoringPositions[objectKey] = data;
    }

    return authoringPositions;
  }

  async markRoomForcedEnd(groupId: string, reason: string) {
    // 관리자 강제종료 시 상태를 명시적으로 전환
    await this.patchState(groupId, {
      status: 'FORCED_END',
      forceExitReason: reason,
    });
  }

  async removeActiveRoom(groupId: string) {
    // 종료된 room은 스냅샷 대상에서 제외
    await this.redis.srem(this.collabActiveRoomsKey, groupId);
  }

  async getSyncState(groupId: string) {
    // 재접속 복구 우선순위: LIVE_STATE -> SNAPSHOT -> EMPTY
    const liveState = await this.readState(groupId);
    const liveVersion = await this.getVersion(groupId);

    if (liveState) {
      return {
        groupId,
        source: 'LIVE_STATE',
        state: liveState,
        serverVersion: liveVersion,
      };
    }

    const snapshotRaw = await this.redis.get(this.collabSnapshotKey(groupId));
    if (!snapshotRaw) {
      return {
        groupId,
        source: 'EMPTY',
        state: null,
        serverVersion: 0,
      };
    }

    const snapshot = JSON.parse(snapshotRaw) as {
      state: Record<string, unknown>;
      serverVersion: number;
      snapshotTs: string;
    };

    return {
      groupId,
      source: 'SNAPSHOT',
      state: snapshot.state,
      serverVersion: snapshot.serverVersion,
      snapshotTs: snapshot.snapshotTs,
    };
  }

  @Cron(CronExpression.EVERY_5_MINUTES)
  async snapshotActiveRooms() {
    // 활성 room 상태를 주기적으로 백업해 재접속 복구 품질을 올림
    const roomIds = await this.redis.smembers(this.collabActiveRoomsKey);

    for (const groupId of roomIds) {
      const state = await this.readState(groupId);
      if (!state) {
        continue;
      }

      const version = await this.getVersion(groupId);
      await this.redis.set(
        this.collabSnapshotKey(groupId),
        JSON.stringify({
          groupId,
          state,
          serverVersion: version,
          snapshotTs: new Date().toISOString(),
        }),
        'EX',
        this.collabSnapshotTtlSeconds,
      );
    }
  }
}
