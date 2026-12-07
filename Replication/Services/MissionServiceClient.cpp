#include "StdAfx.h"
#include "MissionServiceClient.h"

#include "Replication/ReplicationModel.h"

#include <CigServices/ICIGServices.h>
#include <CigServices/IMissionServiceInternal.h>
#include <CrySystem/ISystem.h>
#include <CrySystem/Trace/CigTrace.h>
#include <eastl/vector.h>

CMissionServiceClient::CMissionServiceClient(CReplicationModel* pReplicationModel)
	: m_pReplicationModel(pReplicationModel)
{
}

CMissionServiceClient::~CMissionServiceClient()
{
	m_pReplicationModel = nullptr;
}

void CMissionServiceClient::OnPlayerAddedToReplicationLayer(EntityId playerId)
{
	bool pushedTraceScope = false;
	const STraceId& currentTraceId = STraceScope::GetTraceId();
	bool isZeroTraceId = true;
	for (size_t i = 0; i < sizeof(currentTraceId.uTraceId); ++i)
	{
		if (currentTraceId.uTraceId[i] != 0)
		{
			isZeroTraceId = false;
			break;
		}
	}
	if (isZeroTraceId)
	{
		pushedTraceScope = true;
		STraceScope::Push();
	}

	if (!gEnv->bClient && m_pReplicationModel->GetLocalHostType() == EHostType::Replicant && gEnv->bShardPersistence)
	{
		eastl::vector<IMissionServiceInternal::SOnPlayerJoinShardRequest, eastl::allocator> request;
		request.emplace_back(playerId);

		cigTrace(
			static_cast<ESeverity>(5),
			{ static_cast<ETraceTag>(224), static_cast<ETraceTag>(107), static_cast<ETraceTag>(153) },
			"services.mission.on_player_join_shard Sent",
			"Player $$ joined shard $$",
			STraceScope::GetTraceId(),
			cigTraceFld_entityId<cigTraceFldDef_PlayerId>(playerId),
			cigTraceFld_text<cigTraceFldDef_ShardId>(gEnv->GetShardId()));

		IMissionServiceInternal* pMissionService = gEnv->pCIGServices->GetInternal()->GetMissionServiceInternal();
		pMissionService->OnPlayerJoinShard(gEnv->GetShardId(), request, static_cast<EProfiledSubsystem>(84)).OnResolved(
			[playerId](CigOptionalErrorResult<CigError>&& result)
			{
				if (result)
				{
					cigTrace(
						static_cast<ESeverity>(5),
						{ static_cast<ETraceTag>(224), static_cast<ETraceTag>(107), static_cast<ETraceTag>(153) },
						"services.mission.on_player_join_shard Success",
						"Success. PlayerId: $$, ShardId: $$",
						STraceScope::GetTraceId(),
						cigTraceFld_entityId<cigTraceFldDef_PlayerId>(playerId),
						cigTraceFld_text<cigTraceFldDef_ShardId>(gEnv->GetShardId()));
				}
				else
				{
					cigTrace(
						static_cast<ESeverity>(3),
						{ static_cast<ETraceTag>(224), static_cast<ETraceTag>(107), static_cast<ETraceTag>(153) },
						"services.mission.on_player_join_shard Fail",
						"Failed with Error: $$ - PlayerId: $$, ShardId: $$",
						STraceScope::GetTraceId(),
						result.GetError(),
						cigTraceFld_entityId<cigTraceFldDef_PlayerId>(playerId),
						cigTraceFld_text<cigTraceFldDef_ShardId>(gEnv->GetShardId()));
				}
			}).Detach();
	}

	if (pushedTraceScope)
	{
		STraceScope::Pop();
	}
}

void CMissionServiceClient::OnPlayerRemovedFromReplicationLayer(EntityId playerId)
{
	bool pushedTraceScope = false;
	const STraceId& currentTraceId = STraceScope::GetTraceId();
	bool isZeroTraceId = true;
	for (size_t i = 0; i < sizeof(currentTraceId.uTraceId); ++i)
	{
		if (currentTraceId.uTraceId[i] != 0)
		{
			isZeroTraceId = false;
			break;
		}
	}
	if (isZeroTraceId)
	{
		pushedTraceScope = true;
		STraceScope::Push();
	}

	if (!gEnv->bClient && m_pReplicationModel->GetLocalHostType() == EHostType::Replicant && gEnv->bShardPersistence)
	{
		eastl::vector<IMissionServiceInternal::SOnPlayerLeaveShardRequest, eastl::allocator> request;
		request.emplace_back(playerId);

		cigTrace(
			static_cast<ESeverity>(5),
			{ static_cast<ETraceTag>(224), static_cast<ETraceTag>(107), static_cast<ETraceTag>(153) },
			"services.mission.on_player_leave_shard Sent",
			"Player $$ left shard $$",
			STraceScope::GetTraceId(),
			cigTraceFld_entityId<cigTraceFldDef_PlayerId>(playerId),
			cigTraceFld_text<cigTraceFldDef_ShardId>(gEnv->GetShardId()));

		IMissionServiceInternal* pMissionService = gEnv->pCIGServices->GetInternal()->GetMissionServiceInternal();
		pMissionService->OnPlayerLeaveShard(gEnv->GetShardId(), request, static_cast<EProfiledSubsystem>(84)).OnResolved(
			[playerId](CigOptionalErrorResult<CigError>&& result)
			{
				if (result)
				{
					cigTrace(
						static_cast<ESeverity>(5),
						{ static_cast<ETraceTag>(224), static_cast<ETraceTag>(107), static_cast<ETraceTag>(153) },
						"services.mission.on_player_leave_shard Success",
						"Success. PlayerId: $$, ShardId: $$",
						STraceScope::GetTraceId(),
						cigTraceFld_entityId<cigTraceFldDef_PlayerId>(playerId),
						cigTraceFld_text<cigTraceFldDef_ShardId>(gEnv->GetShardId()));
				}
				else
				{
					cigTrace(
						static_cast<ESeverity>(3),
						{ static_cast<ETraceTag>(224), static_cast<ETraceTag>(107), static_cast<ETraceTag>(153) },
						"services.mission.on_player_leave_shard Fail",
						"Failed with Error: $$ - PlayerId: $$, ShardId: $$",
						STraceScope::GetTraceId(),
						result.GetError(),
						cigTraceFld_entityId<cigTraceFldDef_PlayerId>(playerId),
						cigTraceFld_text<cigTraceFldDef_ShardId>(gEnv->GetShardId()));
				}
			}).Detach();
	}

	if (pushedTraceScope)
	{
		STraceScope::Pop();
	}
}
