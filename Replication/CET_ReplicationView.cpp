#include "StdAfx.h"
#include "CET_ReplicationView.h"
#include "ContextEstablisher.h"
#include "ReplicationView.h"
#include "ReplicationModel.h"
#include "ReplicatedEntity.h"
#include "StreamingBubbleManager.h"
#include "../NetCVars.h"
#include "../Network.h"

#include <CrySystem/ITimer.h>
#include <CrySystem/ISystem.h>
#include <CrySystem/Trace/CigTrace.h>
#include <CrySystem/Profiling/CigProfile.h>

namespace
{
bool HasNonZeroTraceId(const STraceId& traceId)
{
	for (size_t i = 0; i < 16; ++i)
	{
		if (traceId.uTraceId[i] != 0)
		{
			return true;
		}
	}
	return false;
}
}

const char* CCET_ViewChangeState::GetName()
{
	return "ViewChangeState";
}

CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> CCET_ViewChangeState::Step(EContextViewState contextState, unsigned int numRuns, const CTimeValue& runningTime)
{
	CRY_ASSERT(CNetwork::Get()->GetGlobalLock().IsHoldingWriteLock(), "Network global lock is not held by this thread/fiber!");
	CRY_ASSERT(!m_pView->IsDying());
	CRY_ASSERT(contextState < m_nextState);

	m_pView->NotifyModelOfStateChange(m_nextState);
	return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeSuccess(IContextEstablishTask::EResult::Finished);
}

void AddViewChangeStates(CContextEstablisher* pEst, CReplicationView* pView)
{
	EContextViewState prevState = eCVS_Initial;
	for (uint8 i = 1; i < 17; ++i)
	{
		const EContextViewState state = static_cast<EContextViewState>(i);
		std::multimap<EContextViewState, CContextEstablisher::STask>::iterator it = pEst->m_tasks.lower_bound(state);
		if (it != pEst->m_tasks.end() && it->first == state)
		{
			pEst->AddTask(prevState, new CCET_ViewChangeState(pView, state));
			prevState = state;
		}
	}

	pEst->AddTask(prevState, new CCET_ViewChangeState(pView, static_cast<EContextViewState>(17)));
}

const char* CCET_BindRootUnstreamables::GetName()
{
	return "BindRootUnstreamables";
}

CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> CCET_BindRootUnstreamables::Step(EContextViewState contextState, unsigned int numRuns, const CTimeValue& runningTime)
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

	CContextEstablisher* pEstablisher = m_pView->GetEstablisher();
	const STraceId traceId = pEstablisher != nullptr ? pEstablisher->GetCurrentTraceId() : STraceScope::GetTraceId();
	const bool pushedTrace = HasNonZeroTraceId(traceId);
	if (pushedTrace)
	{
		STraceScope::Push(traceId);
	}

	CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> result =
		m_pView->GetReplicationModel()->ViewBindRootUnstreamables(m_pView, m_excludeServerOnly);

	if (pushedTrace)
	{
		STraceScope::Pop();
	}

	return result;
}

void AddBindRootUnstreamables(CContextEstablisher* pEst, EContextViewState state, CReplicationView* pView, bool excludeServerOnly)
{
	pEst->AddTask(state, new CCET_BindRootUnstreamables(pView, excludeServerOnly));
}

const char* CCET_BindSolarSystemRoot::GetName()
{
	return "BindSolarSystemRoot";
}

CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> CCET_BindSolarSystemRoot::Step(EContextViewState contextState, unsigned int numRuns, const CTimeValue& runningTime)
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

	CContextEstablisher* pEstablisher = m_pView->GetEstablisher();
	const STraceId traceId = pEstablisher != nullptr ? pEstablisher->GetCurrentTraceId() : STraceScope::GetTraceId();
	const bool pushedTrace = HasNonZeroTraceId(traceId);
	if (pushedTrace)
	{
		STraceScope::Push(traceId);
	}

	CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> result =
		m_pView->GetReplicationModel()->ViewBindSolarSystemRoot(m_pView, m_excludeServerOnly);

	if (pushedTrace)
	{
		STraceScope::Pop();
	}

	return result;
}

void AddBindSolarSystemRoot(CContextEstablisher* pEst, EContextViewState state, CReplicationView* pView, bool excludeServerOnly)
{
	pEst->AddTask(state, new CCET_BindSolarSystemRoot(pView, excludeServerOnly));
}

const char* CCET_BindSolarSystemUnstreamables::GetName()
{
	return "BindSolarSystemUnstreamables";
}

CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> CCET_BindSolarSystemUnstreamables::Step(EContextViewState contextState, unsigned int numRuns, const CTimeValue& runningTime)
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

	CContextEstablisher* pEstablisher = m_pView->GetEstablisher();
	const STraceId traceId = pEstablisher != nullptr ? pEstablisher->GetCurrentTraceId() : STraceScope::GetTraceId();
	const bool pushedTrace = HasNonZeroTraceId(traceId);
	if (pushedTrace)
	{
		STraceScope::Push(traceId);
	}

	CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> result =
		m_pView->GetReplicationModel()->ViewBindSolarSystemUnstreamables(m_pView, m_excludeServerOnly);

	if (pushedTrace)
	{
		STraceScope::Pop();
	}

	return result;
}

void AddBindSolarSystemUnstreamables(CContextEstablisher* pEst, EContextViewState state, CReplicationView* pView, bool excludeServerOnly)
{
	pEst->AddTask(state, new CCET_BindSolarSystemUnstreamables(pView, excludeServerOnly));
}

const char* CCET_BindAllStreamableEntities::GetName()
{
	return "BindAllStreamableEntities";
}

CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> CCET_BindAllStreamableEntities::Step(EContextViewState contextState, unsigned int numRuns, const CTimeValue& runningTime)
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

	CContextEstablisher* pEstablisher = m_pView->GetEstablisher();
	const STraceId traceId = pEstablisher != nullptr ? pEstablisher->GetCurrentTraceId() : STraceScope::GetTraceId();
	const bool pushedTrace = HasNonZeroTraceId(traceId);
	if (pushedTrace)
	{
		STraceScope::Push(traceId);
	}

	CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> result =
		m_pView->GetReplicationModel()->ViewBindAllStreamableEntities(m_pView, m_excludeServerOnly);

	if (pushedTrace)
	{
		STraceScope::Pop();
	}

	return result;
}

void AddBindAllStreamableEntities(CContextEstablisher* pEst, EContextViewState state, CReplicationView* pView, bool excludeServerOnly)
{
	pEst->AddTask(state, new CCET_BindAllStreamableEntities(pView, excludeServerOnly));
}

const char* CCET_BindAlwaysStreamedInEntities::GetName()
{
	return "BindAlwaysStreamedInEntities";
}

CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> CCET_BindAlwaysStreamedInEntities::Step(EContextViewState contextState, unsigned int numRuns, const CTimeValue& runningTime)
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

	CContextEstablisher* pEstablisher = m_pView->GetEstablisher();
	const STraceId traceId = pEstablisher != nullptr ? pEstablisher->GetCurrentTraceId() : STraceScope::GetTraceId();
	const bool pushedTrace = HasNonZeroTraceId(traceId);
	if (pushedTrace)
	{
		STraceScope::Push(traceId);
	}

	CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> result =
		m_pView->GetReplicationModel()->ViewBindAlwaysStreamedInEntities(m_pView, m_excludeServerOnly);

	if (pushedTrace)
	{
		STraceScope::Pop();
	}

	return result;
}

void AddBindAlwaysStreamedInEntities(CContextEstablisher* pEst, EContextViewState state, CReplicationView* pView, bool excludeServerOnly)
{
	pEst->AddTask(state, new CCET_BindAlwaysStreamedInEntities(pView, excludeServerOnly));
}

const char* CCET_WaitForServerClock::GetName()
{
	return "WaitForServerClock";
}

CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> CCET_WaitForServerClock::Step(EContextViewState contextState, unsigned int numRuns, const CTimeValue& runningTime)
{
	if (gEnv->pTimer->IsServerTimeSyncReady())
	{
		return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeSuccess(IContextEstablishTask::EResult::Finished);
	}

	const CTimeValue timeoutSeconds(CNetCVars::Get().net_server_clock_wait);
	if (runningTime > timeoutSeconds)
	{
		return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeError(
			SDisconnectionInfo(41012, "%s timed out after %.2f seconds waiting for server clock", GetName(), static_cast<float>(runningTime.GetSecondsAsDouble())));
	}

	return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeSuccess(IContextEstablishTask::EResult::Busy);
}

const char* CCET_CreatePlayerStreamingBubble::GetName()
{
	return "CreatePlayerStreamingBubble";
}

CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> CCET_CreatePlayerStreamingBubble::Step(EContextViewState contextState, unsigned int numRuns, const CTimeValue& runningTime)
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

	CReplicationModel* pModel = static_cast<CReplicationModel*>(m_pModel);
	const CigPODWeakPtr<const CReplicatedEntity> pPlayerEntity = pModel->ExternalGetReplicatedEntity(m_playerId);
	if (!pPlayerEntity.IsValid())
	{
		const CTimeValue timeoutSeconds(CNetCVars::Get().net_view_create_player_bubble_wait);
		if (runningTime > timeoutSeconds)
		{
			return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeError(
				SDisconnectionInfo(
					41013,
					"%s timed out after %.2f seconds waiting for player entity %llu",
					GetName(),
					static_cast<float>(runningTime.GetSecondsAsDouble()),
					static_cast<uint64>(m_playerId)));
		}

		return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeSuccess(IContextEstablishTask::EResult::Busy);
	}

	CStreamingBubbleManager* pStreamingBubbleManager = pModel->m_pStreamingBubbleManager.get();
	if (pStreamingBubbleManager != nullptr)
	{
		const std::shared_ptr<IReplicationView> pViewShared = m_pView->weak_from_this().lock();
		const phmap::node_hash_map<EntityId, CryGUID, cig::hash<EntityId>, cig::equal_to<EntityId>, phmap_allocator_adapter<eastl::allocator, std::pair<const EntityId, CryGUID>>>::iterator itBubbleId =
			pStreamingBubbleManager->m_entityToLifetimeBubbleId.find(m_playerId);
		if (itBubbleId != pStreamingBubbleManager->m_entityToLifetimeBubbleId.end())
		{
			const eastl::vector_map<CryGUID, SCachedStreamingBubble, cig::less<CryGUID>>::iterator itCached =
				pStreamingBubbleManager->m_streamingBubbles.lower_bound(itBubbleId->second);
			if (itCached != pStreamingBubbleManager->m_streamingBubbles.end() && !(itBubbleId->second < itCached->first))
			{
				itCached->second.m_playerOwnerView = pViewShared;
				return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeSuccess(IContextEstablishTask::EResult::Finished);
			}
		}
	}

	CryGUID clientGuid;
	gEnv->pSystem->GenerateUUID(clientGuid);

	SActiveStreamingBubble bubble = {};
	bubble.m_uuid = clientGuid;
	bubble.m_parentOffset = Vec3(ZERO);
	bubble.m_fSphereRadius = 0.0f;
	bubble.m_parentEntityId = m_playerId;
	bubble.m_playerOwnerId = m_playerId;
	bubble.m_streamInInstanceEntityIds[0] = EntityId();
	bubble.m_streamInInstanceEntityIds[1] = EntityId();
	bubble.m_ownerType = EStreamingBubbleOwnerType::PlayerOwned;
	bubble.m_mode = static_cast<EStreamingBubbleMode>(1);
	bubble.m_updateBubbleManagedLocally = false;

	pModel->RecvBubbleCreate(std::move(bubble), m_pView->weak_from_this());
	return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeSuccess(IContextEstablishTask::EResult::Finished);
}

void AddCreatePlayerStreamingBubble(CContextEstablisher* pEst, EContextViewState state, IReplicationModel* pModel, CReplicationView* pView, EntityId playerId)
{
	pEst->AddTask(state, new CCET_CreatePlayerStreamingBubble(pModel, pView, playerId));
}

const char* CCET_GrantPlayerOwnedTokens::GetName()
{
	return "GrantPlayerOwnedTokens";
}

CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> CCET_GrantPlayerOwnedTokens::Step(EContextViewState contextState, unsigned int numRuns, const CTimeValue& runningTime)
{
	CReplicationModel* pModel = static_cast<CReplicationModel*>(m_pModel);
	const SNetworkNodeId nodeId = m_pView->GetRemoteNetworkNodeId();
	const EntityId playerId = m_pView->GetClientPlayerEntityId();

	const CigPODWeakPtr<const CReplicatedEntity> pRepEnt = pModel->GetReplicatedEntity(playerId);
	if (pRepEnt.IsValid() && (pRepEnt->m_flags & 0xC) != 0)
	{
		const_cast<CReplicatedEntity*>(pRepEnt.Get())->GrantPlayerOwnedTokens(nodeId);
		return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeSuccess(IContextEstablishTask::EResult::Finished);
	}

	const CTimeValue timeoutSeconds(CNetCVars::Get().net_view_grant_player_owned_tokens_wait_seconds);
	if (runningTime > timeoutSeconds)
	{
		return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeError(
			SDisconnectionInfo(41014, "%s timed out after %.2f seconds waiting to grant player-owned tokens", GetName(), static_cast<float>(runningTime.GetSecondsAsDouble())));
	}

	return CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeSuccess(IContextEstablishTask::EResult::Busy);
}

void AddGrantPlayerOwnedTokens(CContextEstablisher* pEst, EContextViewState state, IReplicationModel* pModel, CReplicationView* pView)
{
	pEst->AddTask(state, new CCET_GrantPlayerOwnedTokens(pModel, pView));
}
