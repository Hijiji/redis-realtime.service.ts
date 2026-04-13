import { OnModuleDestroy, OnModuleInit } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import IORedis from 'ioredis';
import { RealtimeGateway } from '../realtime/realtime.gateway';
import { NotificationService } from './notification.service';
export declare class NotificationConsumer implements OnModuleInit, OnModuleDestroy {
    private readonly connection;
    private readonly configService;
    private readonly realtimeGateway;
    private readonly notificationService;
    private worker?;
    constructor(connection: IORedis, configService: ConfigService, realtimeGateway: RealtimeGateway, notificationService: NotificationService);
    onModuleInit(): Promise<void>;
    private process;
    onModuleDestroy(): Promise<void>;
}
