import { OnModuleDestroy, OnModuleInit } from '@nestjs/common';
import { OnGatewayConnection, OnGatewayDisconnect } from '@nestjs/websockets';
import IORedis from 'ioredis';
import { Server, Socket } from 'socket.io';
import { CollabRealtimeService } from '../collab/collab-realtime.service';
import { CollabAcceptRoomDto, CollabJoinDto, CollabSyncRequestDto, ForceCooTrainingExitDto } from './dto';
export declare class RealtimeGateway implements OnModuleInit, OnModuleDestroy, OnGatewayConnection, OnGatewayDisconnect {
    private readonly collabRealtimeService;
    private readonly redis;
    private readonly collabEventPattern;
    private readonly pubsubServerId;
    private redisPub?;
    private redisSub?;
    private readonly connectedSockets;
    private readonly adminSocketsByUserId;
    server: Server;
    constructor(collabRealtimeService: CollabRealtimeService, redis: IORedis);
    onModuleInit(): Promise<void>;
    onModuleDestroy(): Promise<void>;
    handleConnection(socket: Socket): void;
    handleDisconnect(socket: Socket): void;
    private collabChannel;
    private publishCollabEnvelope;
    private emitCollabEvent;
    private handleCollabPubSubMessage;
    private addAdminSocket;
    private removeAdminSocket;
    emitToAdminByUserId(adminUserId: string, eventName: string, payload: Record<string, unknown>): boolean;
    adminRegister(data: {
        adminUserId: string;
    }, socket: Socket): Promise<void>;
    collabJoin(data: CollabJoinDto, socket: Socket): Promise<void>;
    collabLeave(data: CollabJoinDto, socket: Socket): Promise<void>;
    cooTrainingAccept(data: CollabAcceptRoomDto): Promise<void>;
    forceCooTrainingExit(data: ForceCooTrainingExitDto, socket: Socket): Promise<void>;
    groupAuthoringOwn(data: Record<string, unknown>, socket: Socket): Promise<void>;
    sharePosition(data: Record<string, unknown>, socket: Socket): Promise<void>;
    groupStepMove(data: {
        stepId: number;
    } & Record<string, unknown>, socket: Socket): Promise<void>;
    groupCourseMove(data: {
        courseId: number;
    } & Record<string, unknown>, socket: Socket): Promise<void>;
    collabSyncRequest(data: CollabSyncRequestDto, socket: Socket): Promise<void>;
}
