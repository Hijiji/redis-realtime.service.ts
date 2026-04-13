import { Module } from '@nestjs/common';
import { CollabRealtimeService } from '../collab/collab-realtime.service';
import { RealtimeGateway } from './realtime.gateway';

@Module({
  providers: [RealtimeGateway, CollabRealtimeService],
  exports: [RealtimeGateway, CollabRealtimeService],
})
export class RealtimeModule {}
