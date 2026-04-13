"use strict";
var __decorate = (this && this.__decorate) || function (decorators, target, key, desc) {
    var c = arguments.length, r = c < 3 ? target : desc === null ? desc = Object.getOwnPropertyDescriptor(target, key) : desc, d;
    if (typeof Reflect === "object" && typeof Reflect.decorate === "function") r = Reflect.decorate(decorators, target, key, desc);
    else for (var i = decorators.length - 1; i >= 0; i--) if (d = decorators[i]) r = (c < 3 ? d(r) : c > 3 ? d(target, key, r) : d(target, key)) || r;
    return c > 3 && r && Object.defineProperty(target, key, r), r;
};
var __metadata = (this && this.__metadata) || function (k, v) {
    if (typeof Reflect === "object" && typeof Reflect.metadata === "function") return Reflect.metadata(k, v);
};
var __param = (this && this.__param) || function (paramIndex, decorator) {
    return function (target, key) { decorator(target, key, paramIndex); }
};
Object.defineProperty(exports, "__esModule", { value: true });
exports.CollabRealtimeService = void 0;
const common_1 = require("@nestjs/common");
const schedule_1 = require("@nestjs/schedule");
const ioredis_1 = require("ioredis");
const queue_constants_1 = require("../queue/queue.constants");
let CollabRealtimeService = class CollabRealtimeService {
    constructor(redis) {
        this.redis = redis;
        this.collabActiveRoomsKey = 'collab:rooms:active';
        this.collabSnapshotTtlSeconds = 60 * 60 * 24;
        this.collabStateTtlSeconds = 60 * 60 * 6;
    }
    collabStateKey(groupId) {
        return `collab:room:${groupId}:state`;
    }
    collabVersionKey(groupId) {
        return `collab:room:${groupId}:version`;
    }
    collabSnapshotKey(groupId) {
        return `collab:room:${groupId}:snapshot`;
    }
    async readState(groupId) {
        const raw = await this.redis.get(this.collabStateKey(groupId));
        if (!raw) {
            return null;
        }
        try {
            return JSON.parse(raw);
        }
        catch {
            return null;
        }
    }
    async getVersion(groupId) {
        return Number((await this.redis.get(this.collabVersionKey(groupId))) || 0);
    }
    async nextVersion(groupId) {
        return Number(await this.redis.incr(this.collabVersionKey(groupId)));
    }
    async writeState(groupId, state) {
        await this.redis.set(this.collabStateKey(groupId), JSON.stringify(state), 'EX', this.collabStateTtlSeconds);
        await this.redis.sadd(this.collabActiveRoomsKey, groupId);
    }
    async patchState(groupId, patch) {
        const current = (await this.readState(groupId)) || {};
        const next = {
            ...current,
            ...patch,
            updatedAt: new Date().toISOString(),
        };
        await this.writeState(groupId, next);
        return next;
    }
    async initRoomState(groupId, state) {
        await this.writeState(groupId, {
            ...state,
            status: 'ACTIVE',
            updatedAt: new Date().toISOString(),
        });
        await this.redis.set(this.collabVersionKey(groupId), '0', 'EX', this.collabStateTtlSeconds);
    }
    async ensureRoomActive(groupId) {
        const state = await this.readState(groupId);
        if (!state || state.status !== 'ACTIVE') {
            throw new common_1.BadRequestException('Collaboration room is not active.');
        }
        return state;
    }
    async upsertAuthoringPosition(groupId, data) {
        const state = (await this.readState(groupId)) || {};
        const authoringPositions = (state.authoringPositions || {});
        const objectKey = data.sapId ||
            data.authoringId ||
            data.objectId ||
            data.id;
        if (objectKey) {
            authoringPositions[objectKey] = data;
        }
        return authoringPositions;
    }
    async markRoomForcedEnd(groupId, reason) {
        await this.patchState(groupId, {
            status: 'FORCED_END',
            forceExitReason: reason,
        });
    }
    async removeActiveRoom(groupId) {
        await this.redis.srem(this.collabActiveRoomsKey, groupId);
    }
    async getSyncState(groupId) {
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
        const snapshot = JSON.parse(snapshotRaw);
        return {
            groupId,
            source: 'SNAPSHOT',
            state: snapshot.state,
            serverVersion: snapshot.serverVersion,
            snapshotTs: snapshot.snapshotTs,
        };
    }
    async snapshotActiveRooms() {
        const roomIds = await this.redis.smembers(this.collabActiveRoomsKey);
        for (const groupId of roomIds) {
            const state = await this.readState(groupId);
            if (!state) {
                continue;
            }
            const version = await this.getVersion(groupId);
            await this.redis.set(this.collabSnapshotKey(groupId), JSON.stringify({
                groupId,
                state,
                serverVersion: version,
                snapshotTs: new Date().toISOString(),
            }), 'EX', this.collabSnapshotTtlSeconds);
        }
    }
};
exports.CollabRealtimeService = CollabRealtimeService;
__decorate([
    (0, schedule_1.Cron)(schedule_1.CronExpression.EVERY_5_MINUTES),
    __metadata("design:type", Function),
    __metadata("design:paramtypes", []),
    __metadata("design:returntype", Promise)
], CollabRealtimeService.prototype, "snapshotActiveRooms", null);
exports.CollabRealtimeService = CollabRealtimeService = __decorate([
    (0, common_1.Injectable)(),
    __param(0, (0, common_1.Inject)(queue_constants_1.QUEUE_CONNECTION)),
    __metadata("design:paramtypes", [ioredis_1.default])
], CollabRealtimeService);
//# sourceMappingURL=collab-realtime.service.js.map