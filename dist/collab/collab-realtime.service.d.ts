import IORedis from 'ioredis';
export declare class CollabRealtimeService {
    private readonly redis;
    private readonly collabActiveRoomsKey;
    private readonly collabSnapshotTtlSeconds;
    private readonly collabStateTtlSeconds;
    constructor(redis: IORedis);
    private collabStateKey;
    private collabVersionKey;
    private collabSnapshotKey;
    readState(groupId: string): Promise<Record<string, unknown> | null>;
    getVersion(groupId: string): Promise<number>;
    nextVersion(groupId: string): Promise<number>;
    writeState(groupId: string, state: Record<string, unknown>): Promise<void>;
    patchState(groupId: string, patch: Record<string, unknown>): Promise<{
        updatedAt: string;
    }>;
    initRoomState(groupId: string, state: Record<string, unknown>): Promise<void>;
    ensureRoomActive(groupId: string): Promise<Record<string, unknown>>;
    upsertAuthoringPosition(groupId: string, data: Record<string, unknown>): Promise<Record<string, unknown>>;
    markRoomForcedEnd(groupId: string, reason: string): Promise<void>;
    removeActiveRoom(groupId: string): Promise<void>;
    getSyncState(groupId: string): Promise<{
        groupId: string;
        source: string;
        state: Record<string, unknown>;
        serverVersion: number;
        snapshotTs?: undefined;
    } | {
        groupId: string;
        source: string;
        state: null;
        serverVersion: number;
        snapshotTs?: undefined;
    } | {
        groupId: string;
        source: string;
        state: Record<string, unknown>;
        serverVersion: number;
        snapshotTs: string;
    }>;
    snapshotActiveRooms(): Promise<void>;
}
