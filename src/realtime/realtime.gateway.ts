import {
  BadRequestException,
  Inject,
  OnModuleDestroy,
  OnModuleInit,
} from '@nestjs/common';
import {
  ConnectedSocket,
  MessageBody,
  OnGatewayConnection,
  OnGatewayDisconnect,
  SubscribeMessage,
  WebSocketGateway,
  WebSocketServer,
} from '@nestjs/websockets';
import IORedis from 'ioredis';
import { Server, Socket } from 'socket.io';
import { CollabRealtimeService } from '../collab/collab-realtime.service';
import { QUEUE_CONNECTION } from '../queue/queue.constants';
import {
  CollabAcceptRoomDto,
  CollabJoinDto,
  CollabSyncRequestDto,
  ForceCooTrainingExitDto,
} from './dto';

@WebSocketGateway({
  cors: {
    origin: process.env.WS_CORS_ORIGIN || '*',
  },
})
export class RealtimeGateway
  implements
    OnModuleInit,
    OnModuleDestroy,
    OnGatewayConnection,
    OnGatewayDisconnect
{
  // 모든 협업 room 이벤트 채널 패턴
  private readonly collabEventPattern = 'collab:room:*:events';
  private readonly pubsubServerId = `srv-${process.pid}-${Math.random()
    .toString(36)
    .slice(2, 10)}`;

  private redisPub?: IORedis;
  private redisSub?: IORedis;
  private readonly connectedSockets: Record<string, Socket> = {};
  private readonly adminSocketsByUserId = new Map<string, Set<string>>();

  @WebSocketServer()
  server!: Server;

  constructor(
    private readonly collabRealtimeService: CollabRealtimeService,
    @Inject(QUEUE_CONNECTION)
    private readonly redis: IORedis,
  ) {}

  async onModuleInit() {
    // ioredis는 publish/subscriber를 같은 연결에서 함께 쓰면 subscriber 모드 제약이 생김 -> 분리
    this.redisPub = this.redis.duplicate();
    this.redisSub = this.redis.duplicate();

    // 모든 협업 이벤트 채널 패턴 구독
    await this.redisSub.psubscribe(this.collabEventPattern);
    // pmessage: 패턴 구독에서 메시지가 올 때마다 실행되는 이벤트
    // 역할: Redis pub/sub에 publish된 협업 이벤트를 받아서 해당 room의 모든 클라이언트에게 즉시 전파
    // 흐름: Redis channel → handleCollabPubSubMessage 콜백 → room 클라이언트 emit
    this.redisSub.on('pmessage', (_pattern, channel, message) =>
      this.handleCollabPubSubMessage(channel, message),
    );
  }

  async onModuleDestroy() {
    // 서버 종료 시 Redis pub/sub 정리: 구독 해제 + 연결 종료
    //   패턴 구독을 해제해서 더 이상 메시지를 받지 않도록 함
    //   구독을 해제하지 않으면 Redis 서버에서 이 서버를 계속 구독자로 관리하여 리소스 낭비
    // quit(): Redis 연결 종료 - redisSub, redisPub 각각의 TCP 연결을 정리해서 포트와 메모리 해제
    if (this.redisSub) {
      await this.redisSub.punsubscribe(this.collabEventPattern);
      await this.redisSub.quit();
    }

    if (this.redisPub) {
      await this.redisPub.quit();
    }
  }

  handleConnection(@ConnectedSocket() socket: Socket) {
    this.connectedSockets[socket.id] = socket;
    socket.emit('Connected', { socketId: socket.id });
  }

  handleDisconnect(@ConnectedSocket() socket: Socket) {
    const adminUserId = socket.data?.adminUserId as string | undefined;
    if (adminUserId) {
      this.removeAdminSocket(adminUserId, socket.id);
    }
    delete this.connectedSockets[socket.id];
  }

  /**
   * handleCollabPubSubMessage: Redis pub/sub에서 협업 이벤트를 받아서 room에 전파
   * 1. Redis 채널에서 협업 이벤트 수신
   * 2. 해당 room의 모든 클라이언트에게 즉시 broadcast
   * @param channel
   * @param message
   * @returns
   */
  private async handleCollabPubSubMessage(channel: string, message: string) {
    try {
      // 채널 패턴에서 groupId 추출
      const roomMatch = channel.match(/^collab:room:(.+):events$/);
      if (!roomMatch) {
        return;
      }
      const groupId = roomMatch[1];

      const { eventName, envelope } = JSON.parse(message) as {
        eventName?: string;
        envelope?: Record<string, unknown>;
      };
      if (!eventName || !envelope) {
        return;
      }

      this.server.to(groupId).emit(eventName, envelope);
    } catch {}
  }

  // room 단위 채널: 같은 room에만 이벤트 전달
  private collabChannel(groupId: string) {
    return `collab:room:${groupId}:events`;
  }

  // 협업 이벤트를 Redis pub/sub에 발행하는 헬퍼 메서드
  private async publishCollabEnvelope(
    groupId: string,
    eventName: string,
    envelope: Record<string, unknown>,
  ) {
    if (!this.redisPub) {
      throw new BadRequestException('Redis publisher is not initialized.');
    }

    // Redis pub/sub 발행 payload는 { eventName, envelope } 고정 포맷
    await this.redisPub.publish(
      this.collabChannel(groupId),
      JSON.stringify({ eventName, envelope }),
    );
  }

  // 협업 이벤트를 발행하는 공통 로직 메서드
  private async emitCollabEvent(
    groupId: string,
    eventName: string,
    payload: Record<string, unknown>,
    socket: Socket,
    statePatch?: Record<string, unknown>,
  ) {
    // ACTIVE room 여부 확인
    await this.collabRealtimeService.ensureRoomActive(groupId);
    //버전 증가 -이벤트 순서 보장
    const version = await this.collabRealtimeService.nextVersion(groupId);

    //상태 변경 이벤트일 경우, Redis room에 상태 반영
    if (statePatch) {
      await this.collabRealtimeService.patchState(groupId, statePatch);
    }

    const envelope = {
      ...payload,
      groupId,
      serverVersion: version,
      serverTs: new Date().toISOString(),
    };

    // Pub/Sub에 발행하면 모든 인스턴스가 수신해서 각자 room으로 전파
    await this.publishCollabEnvelope(groupId, eventName, envelope);
    return envelope;
  }

  private addAdminSocket(adminUserId: string, socketId: string) {
    const existing =
      this.adminSocketsByUserId.get(adminUserId) || new Set<string>();
    existing.add(socketId);
    this.adminSocketsByUserId.set(adminUserId, existing);
  }

  private removeAdminSocket(adminUserId: string, socketId: string) {
    const existing = this.adminSocketsByUserId.get(adminUserId);
    if (!existing) {
      return;
    }

    existing.delete(socketId);
    if (existing.size === 0) {
      this.adminSocketsByUserId.delete(adminUserId);
      return;
    }

    this.adminSocketsByUserId.set(adminUserId, existing);
  }

  emitToAdminByUserId(
    adminUserId: string,
    eventName: string,
    payload: Record<string, unknown>,
  ): boolean {
    // Queue consumer에서 특정 관리자에게만 실시간 알림 emit할 때 사용
    const socketIds = this.adminSocketsByUserId.get(adminUserId);
    if (!socketIds || socketIds.size === 0) {
      return false;
    }

    socketIds.forEach((socketId) => {
      this.server.to(socketId).emit(eventName, payload);
    });

    return true;
  }

  @SubscribeMessage('AdminRegister')
  async adminRegister(
    @MessageBody() data: { adminUserId: string },
    @ConnectedSocket() socket: Socket,
  ) {
    if (!data?.adminUserId) {
      throw new BadRequestException('adminUserId is required.');
    }

    socket.data.adminUserId = data.adminUserId;
    this.addAdminSocket(data.adminUserId, socket.id);
    socket.emit('AdminRegisterResult', { adminUserId: data.adminUserId });
  }

  @SubscribeMessage('CollabJoin')
  async collabJoin(
    @MessageBody() data: CollabJoinDto,
    @ConnectedSocket() socket: Socket,
  ) {
    await socket.join(data.groupId);
    socket.data.groupId = data.groupId;

    socket.emit('CollabJoinResult', { groupId: data.groupId });
  }

  @SubscribeMessage('CollabLeave')
  async collabLeave(
    @MessageBody() data: CollabJoinDto,
    @ConnectedSocket() socket: Socket,
  ) {
    await socket.leave(data.groupId);
    if (socket.data.groupId === data.groupId) {
      socket.data.groupId = undefined;
    }

    socket.emit('CollabLeaveResult', { groupId: data.groupId });
  }

  @SubscribeMessage('CooTrainingAccept')
  async cooTrainingAccept(@MessageBody() data: CollabAcceptRoomDto) {
    await this.collabRealtimeService.initRoomState(data.groupId, {
      groupId: data.groupId,
      trainingId: data.trainingId,
      trainingName: data.trainingName,
      stepId: 0,
      courseId: 0,
      authoringPositions: {},
    });

    this.server.in(data.groupId).emit('CooTrainingAcceptResult', {
      groupId: data.groupId,
    });
  }

  @SubscribeMessage('ForceCooTrainingExit')
  async forceCooTrainingExit(
    @MessageBody() data: ForceCooTrainingExitDto,
    @ConnectedSocket() socket: Socket,
  ) {
    const groupId =
      data.groupId || (socket.data?.groupId as string | undefined);
    if (!groupId) {
      throw new BadRequestException('groupId is required.');
    }

    const reason = data.reason || 'ADMIN_FORCE_EXIT';
    // room 상태를 강제종료로 표기해 후속 이벤트를 차단
    await this.collabRealtimeService.markRoomForcedEnd(groupId, reason);
    const version = await this.collabRealtimeService.nextVersion(groupId);

    // pub/sub + room emit을 같이 써서 동일 인스턴스/다른 인스턴스 모두 빠르게 반영
    await this.publishCollabEnvelope(groupId, 'ForceCooTrainingExit', {
      groupId,
      reason,
      serverVersion: version,
      serverTs: new Date().toISOString(),
    });

    await this.collabRealtimeService.removeActiveRoom(groupId);
    this.server.to(groupId).emit('ForceCooTrainingExit', {
      groupId,
      reason,
      serverVersion: version,
      serverTs: new Date().toISOString(),
    });

    (data.userList || []).forEach((userId) => {
      this.server.emit('ForceCooTrainingExitUser', { userId, groupId, reason });
    });
  }

  @SubscribeMessage('GroupAuthoringOwn')
  async groupAuthoringOwn(
    @MessageBody() data: Record<string, unknown>,
    @ConnectedSocket() socket: Socket,
  ) {
    const groupId = socket.data?.groupId as string | undefined;
    if (!groupId) {
      throw new BadRequestException('groupId is required.');
    }

    await this.emitCollabEvent(groupId, 'GroupAuthoringOwn', data, socket, {
      lastAuthoringOwn: data,
    });
  }

  @SubscribeMessage('SharePosition')
  async sharePosition(
    @MessageBody() data: Record<string, unknown>,
    @ConnectedSocket() socket: Socket,
  ) {
    const groupId = socket.data?.groupId as string | undefined;
    if (!groupId) {
      throw new BadRequestException('groupId is required.');
    }

    const authoringPositions =
      await this.collabRealtimeService.upsertAuthoringPosition(groupId, data);

    await this.emitCollabEvent(groupId, 'SharePosition', data, socket, {
      lastSharedPosition: data,
      authoringPositions,
    });
  }

  @SubscribeMessage('GroupStepMove')
  async groupStepMove(
    @MessageBody() data: { stepId: number } & Record<string, unknown>,
    @ConnectedSocket() socket: Socket,
  ) {
    const groupId = socket.data?.groupId as string | undefined;
    if (!groupId) {
      throw new BadRequestException('groupId is required.');
    }

    await this.emitCollabEvent(groupId, 'GroupStepMove', data, socket, {
      stepId: data.stepId,
    });
  }

  @SubscribeMessage('GroupCourseMove')
  async groupCourseMove(
    @MessageBody() data: { courseId: number } & Record<string, unknown>,
    @ConnectedSocket() socket: Socket,
  ) {
    const groupId = socket.data?.groupId as string | undefined;
    if (!groupId) {
      throw new BadRequestException('groupId is required.');
    }

    await this.emitCollabEvent(groupId, 'GroupCourseMove', data, socket, {
      courseId: data.courseId,
    });
  }

  @SubscribeMessage('CollabSyncRequest')
  async collabSyncRequest(
    @MessageBody() data: CollabSyncRequestDto,
    @ConnectedSocket() socket: Socket,
  ) {
    const groupId =
      data.groupId || (socket.data?.groupId as string | undefined);
    if (!groupId) {
      throw new BadRequestException('groupId is required.');
    }

    socket.emit(
      'CollabSyncResult',
      await this.collabRealtimeService.getSyncState(groupId),
    );
  }
}
