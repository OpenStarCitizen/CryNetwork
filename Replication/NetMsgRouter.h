#pragma once

#include <cstdint>

enum ENetMsgType : int32_t
{
	TestMessage = 0x0,
	ForceRebindEntity = 0x1,
	DebugServerInfo = 0x2,
	DebugAuthorityChangeInfo = 0x3,
	ProcessInfo = 0x4,
	ShardId = 0x5,
	ViewChangeState = 0x6,
	StowRequest = 0x7,
	BuryRequest = 0x8,
	EntityBindIndependentlyStreamable = 0x9,
	EntityUnbindIndependentlyStreamable = 0xA,
	EntityLayoutChange = 0xB,
	EntityLayoutConfirmed = 0xC,
	EntityLayoutFinal = 0xD,
	EntityLayoutMismatch = 0xE,
	EntityLayoutCompareAndDisconnect = 0xF,
	EntitySnapshotUpdate = 0x10,
	EntitySnapshotFlush = 0x11,
	EntityRemoteMethod = 0x12,
	EntityRemoteMethodResponse = 0x13,
	EntityRemoteMethodFrom = 0x14,
	EntityTokenRequest = 0x15,
	EntityTokenRelease = 0x16,
	EntityTokenEvent = 0x17,
	EntityTeleport = 0x18,
	EntityTeleportNotification = 0x19,
	BindBatchBegin = 0x1A,
	BindBatchAddBind = 0x1B,
	BindBatchWaitingForAsyncSpawns = 0x1C,
	BindBatchAsyncSpawnsCompleted = 0x1D,
	BindBatchEnd = 0x1E,
	UnbindBatch = 0x1F,
	UnbindBatchBegin = 0x20,
	UnbindBatchAddUnbind = 0x21,
	UnbindBatchEnd = 0x22,
	AuthorityBatch = 0x23,
	AuthorityBatchBegin = 0x24,
	AuthorityBatchAdd = 0x25,
	AuthorityBatchEnd = 0x26,
	StreamingBubbleCreate = 0x27,
	StreamingBubbleUpdate = 0x28,
	StreamingBubbleRemove = 0x29,
	UpdateBubbleCreate = 0x2A,
	UpdateBubbleRemove = 0x2B,
	PlayerInstanceId = 0x2C,
	GameContextInfo = 0x2D,
	GameDataHashes = 0x2E,
	GameMsgToServer = 0x2F,
	GameMsgToClient = 0x30,
	GameMsgBroadcast = 0x31,
	LocationResolutionRequest = 0x32,
	LocationResolutionCancellation = 0x33,
	LocationResolutionResult = 0x34,
	BlockGameSimulation = 0x35,
	SetDebugTerritoryName = 0x36,
	ReleasePlayerFromShard = 0x37,
	LoadBalancingCost = 0x38,
	NUM_NET_MSG_TYPES = 0x39,
};

class CNetMsgRouter
{
public:
	struct alignas(32) SInitializer
	{
		ENetMsgType m_ident;
	};

	const char* GetNetMsgTypeName(uint32_t ident) const;
};
