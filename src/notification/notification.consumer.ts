import { Inject, Injectable, OnModuleDestroy, OnModuleInit } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { Job, Worker } from 'bullmq';
import IORedis from 'ioredis';
import { RealtimeGateway } from '../realtime/realtime.gateway';
import { JOB_NAME, QUEUE_CONNECTION, QUEUE_NAME } from '../queue/queue.constants';
import { NotificationService } from './notification.service';

@Injectable()
export class NotificationConsumer implements OnModuleInit, OnModuleDestroy {
  // 앱 내부 Worker 1개를 띄워 큐를 소비
  private worker?: Worker;

  constructor(
    @Inject(QUEUE_CONNECTION)
    private readonly connection: IORedis,
    private readonly configService: ConfigService,
    private readonly realtimeGateway: RealtimeGateway,
    private readonly notificationService: NotificationService,
  ) {}

  async onModuleInit() {
    // 운영 중 worker on/off를 환경변수로 제어 가능
    const enabled =
      (this.configService.get<string>('NOTIFICATION_WORKER_ENABLED') || 'true') ===
      'true';
    if (!enabled) {
      return;
    }

    this.worker = new Worker(
      QUEUE_NAME.TRAINING_NOTIFICATION,
      async (job: Job) => this.process(job),
      {
        connection: this.connection,
        // 동시에 처리할 job 수
        concurrency: Number(
          this.configService.get<string>('NOTIFICATION_WORKER_CONCURRENCY') || 5,
        ),
      },
    );
  }

  private async process(job: Job) {
    if (job.name !== JOB_NAME.TRAINING_START) {
      return;
    }

    const { notificationId, adminUserId, eventName, payload } = job.data || {};

    // 관리자 소켓이 온라인일 때만 실시간 전달 성공으로 판단
    const delivered = this.realtimeGateway.emitToAdminByUserId(
      adminUserId,
      eventName,
      payload,
    );

    // 실제 전달 성공한 경우에만 deliveredAt 기록
    if (notificationId && delivered) {
      await this.notificationService.markDelivered(Number(notificationId));
    }
  }

  async onModuleDestroy() {
    if (this.worker) {
      await this.worker.close();
    }
  }
}
