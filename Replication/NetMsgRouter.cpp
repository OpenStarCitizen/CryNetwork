#include "StdAfx.h"
#include "NetMsgRouter.h"

namespace
{
	const char* const g_messageNames[NUM_NET_MSG_TYPES + 1] =
	{
		"TestMessage",
		"ForceRebindEntity",
		"DebugServerInfo",
		"DebugAuthorityChangeInfo",
		"ProcessInfo",
		"ShardId",
		"ViewChangeState",
		"StowRequest",
		"BuryRequest",
		"EntityBindIndependentlyStreamable",
		"EntityUnbindIndependentlyStreamable",
		"EntityLayoutChange",
		"EntityLayoutConfirmed",
		"EntityLayoutFinal",
		"EntityLayoutMismatch",
		"EntityLayoutCompareAndDisconnect",
		"EntitySnapshotUpdate",
		"EntitySnapshotFlush",
		"EntityRemoteMethod",
		"EntityRemoteMethodResponse",
		"EntityRemoteMethodFrom",
		"EntityTokenRequest",
		"EntityTokenRelease",
		"EntityTokenEvent",
		"EntityTeleport",
		"EntityTeleportNotification",
		"BindBatchBegin",
		"BindBatchAddBind",
		"BindBatchWaitingForAsyncSpawns",
		"BindBatchAsyncSpawnsCompleted",
		"BindBatchEnd",
		"UnbindBatch",
		"UnbindBatchBegin",
		"UnbindBatchAddUnbind",
		"UnbindBatchEnd",
		"AuthorityBatch",
		"AuthorityBatchBegin",
		"AuthorityBatchAdd",
		"AuthorityBatchEnd",
		"StreamingBubbleCreate",
		"StreamingBubbleUpdate",
		"StreamingBubbleRemove",
		"UpdateBubbleCreate",
		"UpdateBubbleRemove",
		"PlayerInstanceId",
		"GameContextInfo",
		"GameDataHashes",
		"GameMsgToServer",
		"GameMsgToClient",
		"GameMsgBroadcast",
		"LocationResolutionRequest",
		"LocationResolutionCancellation",
		"LocationResolutionResult",
		"BlockGameSimulation",
		"SetDebugTerritoryName",
		"ReleasePlayerFromShard",
		"LoadBalancingCost",
		"Unnamed_Int",
	};
}

const char* CNetMsgRouter::GetNetMsgTypeName(uint32_t ident) const
{
	if (ident >= NUM_NET_MSG_TYPES)
	{
		return "NetMsgTypeId is out of range";
	}
	return g_messageNames[ident];
}
