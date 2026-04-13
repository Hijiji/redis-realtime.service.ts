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
  implements OnModuleInit, OnModuleDestroy, OnGatewayConnection, OnGatewayDisconnect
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
    // ioredis는 publish/subscriber를 같은 연결에서 함께 쓰면 subscriber 모드 제약이 생겨 분리
    this.redisPub = this.redis.duplicate();
    this.redisSub = this.redis.duplicate();

    // 협업 이벤트 채널 패턴 구독
    await this.redisSub.psubscribe(this.collabEventPattern);
    // Redis에서 받은 메시지를 room broadcast로 브릿지
    this.redisSub.on('pmessage', (_pattern, channel, message) =>
      this.handleCollabPubSubMessage(channel, message),
    );
  }

  async onModuleDestroy() {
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

  private collabChannel(groupId: string) {
    // room 단위 채널: 같은 room에만 이벤트 전달
    return `collab:room:${groupId}:events`;
  }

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

  private async emitCollabEvent(
    groupId: string,
    eventName: string,
    payload: Record<string, unknown>,
    socket: Socket,
    statePatch?: Record<string, unknown>,
  ) {
    // ACTIVE room에서만 발행 허용
    await this.collabRealtimeService.ensureRoomActive(groupId);
    // 이벤트 순서 보장을 위한 서버 버전 증가
    const version = await this.collabRealtimeService.nextVersion(groupId);

    if (statePatch) {
      // 상태 변경 이벤트는 Redis room 상태에도 반영
      await this.collabRealtimeService.patchState(groupId, statePatch);
    }

    const envelope = {
      ...payload,
      groupId,
      serverVersion: version,
      serverTs: new Date().toISOString(),
      sourceServerId: this.pubsubServerId,
      sourceSocketId: socket.id,
    };

    // Pub/Sub에 발행하면 모든 인스턴스가 수신해서 각자 room으로 전파
    await this.publishCollabEnvelope(groupId, eventName, envelope);
    return envelope;
  }

  private async handleCollabPubSubMessage(channel: string, message: string) {
    try {
      // channel: collab:room:{groupId}:events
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

      // 같은 room 참여자에게만 브로드캐스트
      this.server.to(groupId).emit(eventName, envelope);

      if (
        envelope.sourceServerId === this.pubsubServerId &&
        typeof envelope.sourceSocketId === 'string'
      ) {
        // source socket도 동일 room이면 재전송해서 즉시 반영 감을 맞춤
        const sourceSocket = this.connectedSockets[envelope.sourceSocketId];
        if (sourceSocket?.data?.groupId === groupId) {
          this.server.to(envelope.sourceSocketId).emit(eventName, envelope);
        }
      }
    } catch {
      // 메시지 한 건 오류로 전체 pub/sub 루프가 멈추지 않게 보호
    }
  }

  private addAdminSocket(adminUserId: string, socketId: string) {
    const existing = this.adminSocketsByUserId.get(adminUserId) || new Set<string>();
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
    const groupId = data.groupId || (socket.data?.groupId as string | undefined);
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
      sourceServerId: this.pubsubServerId,
      sourceSocketId: socket.id,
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

    const authoringPositions = await this.collabRealtimeService.upsertAuthoringPosition(
      groupId,
      data,
    );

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
    const groupId = data.groupId || (socket.data?.groupId as string | undefined);
    if (!groupId) {
      throw new BadRequestException('groupId is required.');
    }

    socket.emit('CollabSyncResult', await this.collabRealtimeService.getSyncState(groupId));
  }
}
