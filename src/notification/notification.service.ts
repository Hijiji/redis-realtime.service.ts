import { Inject, Injectable, NotFoundException, OnModuleDestroy } from '@nestjs/common';
import { Queue } from 'bullmq';
import IORedis from 'ioredis';
import {
  JOB_NAME,
  QUEUE_CONNECTION,
  TRAINING_NOTIFICATION_QUEUE,
} from '../queue/queue.constants';
import { TrainingStartNotificationDto } from './dto/training-start-notification.dto';

export interface NotificationRecord {
  notificationId: number;
  adminUserId: string;
  eventType: string;
  status: 'UNREAD' | 'READ';
  payload: TrainingStartNotificationDto;
  createdAt: string;
  readAt?: string;
  deliveredAt?: string;
}

@Injectable()
export class NotificationService implements OnModuleDestroy {
  // 알림 ID 시퀀스 (Redis INCR)
  private readonly notificationIdSeq = 'notification:id:seq';

  constructor(
    @Inject(TRAINING_NOTIFICATION_QUEUE)
    private readonly queue: Queue,
    @Inject(QUEUE_CONNECTION)
    private readonly redis: IORedis,
  ) {}

  private notificationKey(notificationId: number) {
    // 알림 본문(JSON) 저장 키
    return `notification:${notificationId}`;
  }

  private adminUnreadKey(adminUserId: string) {
    // 관리자별 미확인 알림 집합(Set)
    return `notification:admin:${adminUserId}:unread`;
  }

  async getUnreadNotifications(adminUserId: string) {
    // 미확인 ID 목록을 읽고, 존재하지 않는 키는 set에서 정리
    const notificationIds = await this.redis.smembers(this.adminUnreadKey(adminUserId));

    const unreadList: NotificationRecord[] = [];
    for (const idRaw of notificationIds) {
      const id = Number(idRaw);
      if (Number.isNaN(id)) {
        continue;
      }

      const raw = await this.redis.get(this.notificationKey(id));
      if (!raw) {
        await this.redis.srem(this.adminUnreadKey(adminUserId), String(id));
        continue;
      }

      unreadList.push(JSON.parse(raw) as NotificationRecord);
    }

    unreadList.sort((a, b) =>
      a.createdAt < b.createdAt ? 1 : -1,
    );

    return {
      unreadList,
      unreadCount: unreadList.length,
    };
  }

  async readNotification(notificationId: number, adminUserId: string) {
    const key = this.notificationKey(notificationId);
    const raw = await this.redis.get(key);
    if (!raw) {
      throw new NotFoundException('Notification not found.');
    }

    const data = JSON.parse(raw) as NotificationRecord;
    if (data.adminUserId !== adminUserId) {
      throw new NotFoundException('Notification not found for this admin user.');
    }

    data.status = 'READ';
    data.readAt = new Date().toISOString();

    await this.redis.set(key, JSON.stringify(data), 'EX', 60 * 60 * 24 * 30);
    await this.redis.srem(this.adminUnreadKey(adminUserId), String(notificationId));

    return {
      notificationId,
      status: 'READ',
    };
  }

  async publishTrainingStartNotification(
    data: TrainingStartNotificationDto,
  ): Promise<number[]> {
    // 기본 이벤트명은 기존 프로젝트와 동일하게 유지
    const eventName = data.eventName || 'TrainingStartAlarm';
    const notificationIds: number[] = [];

    for (const adminUserId of data.adminUserIds) {
      // 1) 먼저 Redis에 UNREAD 상태를 저장해서 내구성 확보
      const notificationId = Number(await this.redis.incr(this.notificationIdSeq));
      const payloadToStore: NotificationRecord = {
        notificationId,
        adminUserId,
        eventType: 'TRAINING_START',
        status: 'UNREAD',
        payload: data,
        createdAt: new Date().toISOString(),
      };

      await this.redis.set(
        this.notificationKey(notificationId),
        JSON.stringify(payloadToStore),
        'EX',
        60 * 60 * 24 * 30,
      );
      await this.redis.sadd(this.adminUnreadKey(adminUserId), String(notificationId));

      // 2) 그 다음 Queue에 적재해서 비동기 실시간 전달
      await this.queue.add(
        JOB_NAME.TRAINING_START,
        {
          notificationId,
          adminUserId,
          eventName,
          payload: {
            notificationId,
            userId: data.userId,
            trainingId: data.trainingId,
            courseId: data.courseId,
            stepId: data.stepId,
            trainingMode: data.trainingMode,
          },
        },
        {
          jobId: `training-start-${notificationId}`,
          attempts: 3,
          // 일시 장애 시 지수 백오프로 재시도
          backoff: {
            type: 'exponential',
            delay: 1000,
          },
        },
      );

      notificationIds.push(notificationId);
    }

    return notificationIds;
  }

  async markDelivered(notificationId: number) {
    // 실제 socket emit 성공 시점만 deliveredAt 기록
    const raw = await this.redis.get(this.notificationKey(notificationId));
    if (!raw) {
      return;
    }

    const data = JSON.parse(raw) as NotificationRecord;
    data.deliveredAt = new Date().toISOString();

    await this.redis.set(
      this.notificationKey(notificationId),
      JSON.stringify(data),
      'EX',
      60 * 60 * 24 * 30,
    );
  }

  async onModuleDestroy() {
    if (this.queue) {
      await this.queue.close();
    }
  }
}
