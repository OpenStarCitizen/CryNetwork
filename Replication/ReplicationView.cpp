#include "StdAfx.h"
#include "ReplicationView.h"

#include <algorithm>
#include <map>
#include <set>
#include <utility>

#include "NetCVars.h"
#include "Network.h"
#include "Replication/IReplicationModel.h"
#include "Replication/ReplicatedEntity.h"
#include "Replication/ReplicatedEntityLookupId.h"
#include "Replication/ReplicatedEntityView.h"

namespace
{
	const SDebugServerInfo g_emptyDebugServerInfo;
	const char* const g_bindStateNames[4] = { "Unbound", "Binding", "Bound", "Unbinding" };
	SBackgroundJobRefillQueue* g_asyncDeleteViewRefillQueue = nullptr;
}

CReplicationView::CReplicationView(CryStringT<char>&& name, IReplicationModel* pReplicationModel, SConnectionId connectionId)
	: m_repEntViewPtrList()
	, m_connectionId(std::move(connectionId))
	, m_name(std::move(name))
	, m_initTime(gEnv->pTimer->GetAsyncTime())
	, m_bDead(false)
	, m_pEstablisher(nullptr)
	, m_localState(eCVS_Initial)
	, m_modelState(eCVS_Initial)
	, m_ownedBubbleIds()
	, m_streamablesBoundCount(0)
	, m_pReplicationModel(pReplicationModel)
	, m_schedulerPhaseMask(0)
{
	CRY_ASSERT(pReplicationModel != nullptr);
	CRY_ASSERT(connectionId != SConnectionId());
	m_repEntViewPtrList.reserve(149796);
}

CReplicationView::~CReplicationView()
{
	CRY_ASSERT_MESSAGE(!m_pReplicationModel, "Must call Unsubscribe before destroying a CReplicationView");

	unsigned int numDestroyedRepEntViews = 0;
	for (TRepEntViewPtrList::iterator it = m_repEntViewPtrList.begin(); it != m_repEntViewPtrList.end(); ++it)
	{
		CigPODWeakPtr<CReplicatedEntityView> pRepEntView = it->second;
		if (pRepEntView.IsValid())
		{
			++numDestroyedRepEntViews;
			delete pRepEntView.Get();
		}
	}
	m_repEntViewPtrList.clear();

	cigTrace(
		static_cast<ESeverity>(6),
		{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144) },
		"View Destroyed",
		"connectionId=[$$, $$], numDestroyedRepEntViews=$$",
		cigTraceFld_UInt(m_connectionId.GetIndex()),
		cigTraceFld_UInt(m_connectionId.GetSalt()),
		cigTraceFld_UInt(numDestroyedRepEntViews));
}

void CReplicationView::ReplicationViewDeleter(IReplicationView* pView)
{
	if (gEnv->pJobManager != nullptr)
	{
		SBackgroundJob asyncDelete;
		asyncDelete.pWaitState = nullptr;
		asyncDelete.eSubSystem = PROFILE_NETWORK;
		asyncDelete.sJobName = "AsyncDeleteView";
		asyncDelete.bRunAsBackgroundJob = true;
		asyncDelete.ePriority = JobManager::PRIORITY_NORMAL;
		if (g_asyncDeleteViewRefillQueue == nullptr)
		{
			gEnv->pJobManager->RegisterRefillQueue(&g_asyncDeleteViewRefillQueue);
		}
		asyncDelete.pFunctor.pRefillQueue = g_asyncDeleteViewRefillQueue;
		asyncDelete.pFunctor.pFunctor = [pView]()
		{
			delete pView;
		};
		gEnv->pJobManager->SubmitBackgroundWork(&asyncDelete);
	}
	else
	{
		delete pView;
	}
}

void CReplicationView::ClearAllState()
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

	if (m_pReplicationModel != nullptr)
	{
		for (eastl::vector_set<CryGUID, cig::less<CryGUID>, eastl::allocator, eastl::vector<CryGUID, eastl::allocator>>::const_iterator it = m_ownedBubbleIds.begin(); it != m_ownedBubbleIds.end(); ++it)
		{
			m_pReplicationModel->RecvBubbleRemove(*it);
		}
	}
	else
	{
		CRY_ASSERT_MESSAGE(m_repEntViewPtrList.empty(), "%s called while m_pReplicationModel is null but replicated entity view list isn't empty", __FUNCTION__);
	}
}

void CReplicationView::UnregisterFromModel(EDisconnectionCause disconnectionCause)
{
	if (GetRemoteHostType() == EHostType::GameServer && gEnv->bDedicated)
	{
		ICIGServicesInternal* pServicesInternal = gEnv->pCIGServices->GetInternal();
		IShardSupervisorService* pShardSupervisor = pServicesInternal->GetShardSupervisorService();
		if (pShardSupervisor != nullptr)
		{
			const CTimeValue uptime = gEnv->pTimer->GetAsyncTime() - m_initTime;
			pShardSupervisor->NotifyServerDisconnect(disconnectionCause, uptime, m_localState >= eCVS_ReadyToStream);
		}
	}

	CReplicationView::ClearAllState();

	IReplicationModel* pModel = m_pReplicationModel;
	m_pReplicationModel = nullptr;
	if (pModel != nullptr)
	{
		pModel->Unsubscribe(shared_from_this());
	}
}

const char* CReplicationView::GetName() const
{
	return m_name.c_str();
}

bool CReplicationView::IsDying() const
{
	return m_bDead;
}

SNetworkNodeId CReplicationView::GetRemoteNetworkNodeId() const
{
	return SNetworkNodeId();
}

EHostType CReplicationView::GetRemoteHostType() const
{
	return static_cast<EHostType>(0);
}

const SConnectionId& CReplicationView::GetConnectionId() const
{
	return m_connectionId;
}

const char* CReplicationView::GetUnitClaimLabel() const
{
	return "";
}

EntityId CReplicationView::GetClientPlayerEntityId() const
{
	return INVALID_ENTITYID;
}

const SDebugServerInfo& CReplicationView::GetDebugServerInfo() const
{
	return g_emptyDebugServerInfo;
}

const char* CReplicationView::GetProcessName() const
{
	return "";
}

CigResult<EContextEstablisherTickResult, SDisconnectionInfo> CReplicationView::TickEstablisher()
{
	if (m_pEstablisher == nullptr || m_bDead)
	{
		return CigResult<EContextEstablisherTickResult, SDisconnectionInfo>::MakeSuccess(static_cast<EContextEstablisherTickResult>(1));
	}

	CigResult<EContextEstablisherTickResult, SDisconnectionInfo> result = m_pEstablisher->StepTo(m_modelState);
	if (result && result.GetSuccess() == static_cast<EContextEstablisherTickResult>(1))
	{
		m_pEstablisher.reset();
	}
	return result;
}

bool CReplicationView::IsReadyForAuthority(CigPODWeakPtr<const CReplicatedEntity> pRepEnt) const
{
	return GetReplicatedEntityView(pRepEnt).IsValid();
}

void CReplicationView::OnModelChangedState(EContextViewState state)
{
	CRY_ASSERT(state < eCVS_NUM_STATES);
	if (m_modelState < state)
	{
		m_modelState = state;
	}
}

void CReplicationView::Disconnect(SDisconnectionInfo&& info)
{
	if (!m_bDead)
	{
		m_bDead = true;
		DisconnectImpl(std::move(info));
		UnregisterFromModel(info.cause);
	}
}

void CReplicationView::DisconnectImpl(SDisconnectionInfo&& info)
{
}

void CReplicationView::ScheduleWriteMessages()
{
}

void CReplicationView::SendGameNetMsgToServer(const SNetworkNodeId& fromNodeId, EntityId fromEntityId, CBitStream& stream)
{
}

void CReplicationView::SendGameNetMsgToClient(const SNetworkNodeId& fromNodeId, CBitStream& stream)
{
}

void CReplicationView::SendGameNetMsgBroadcast(const SNetworkNodeId& fromNodeId, CBitStream& stream)
{
}

void CReplicationView::SendForceRebindEntity(EntityId entityId)
{
}

void CReplicationView::SendDebugServerInfo(const SDebugServerInfo& info)
{
}

void CReplicationView::SendDebugAuthorityChangeInfo(const eastl::string_view& info)
{
}

void CReplicationView::SendLoadBalancingCost(float cost)
{
}

void CReplicationView::SendReleasePlayerFromShard(EntityId entityId, const SDisconnectionInfo& info, const std::vector<SStowRequest>& stowRequests)
{
}

bool CReplicationView::Bind(const eastl::span<CigPODWeakPtr<const CReplicatedEntity>>& entitiesToBind)
{
	std::vector<eastl::span<CigPODWeakPtr<const CReplicatedEntity>>, TempAllocator<eastl::span<CigPODWeakPtr<const CReplicatedEntity>>>> batches;
	batches.push_back(entitiesToBind);
	return Bind(batches);
}

bool CReplicationView::Bind(const std::vector<eastl::span<CigPODWeakPtr<const CReplicatedEntity>>, TempAllocator<eastl::span<CigPODWeakPtr<const CReplicatedEntity>>>>& batches)
{
	return false;
}

bool CReplicationView::Unbind(const eastl::span<CigPODWeakPtr<const CReplicatedEntity>>& entitiesToUnbind)
{
	std::vector<eastl::span<CigPODWeakPtr<const CReplicatedEntity>>, TempAllocator<eastl::span<CigPODWeakPtr<const CReplicatedEntity>>>> batches;
	batches.push_back(entitiesToUnbind);
	return Unbind(batches);
}

bool CReplicationView::Unbind(const std::vector<eastl::span<CigPODWeakPtr<const CReplicatedEntity>>, TempAllocator<eastl::span<CigPODWeakPtr<const CReplicatedEntity>>>>& batches)
{
	return false;
}

bool CReplicationView::BindIndependentlyStreamable(CigPODWeakPtr<const CReplicatedEntity> pRepEnt)
{
	return false;
}

bool CReplicationView::UnbindIndependentlyStreamable(CigPODWeakPtr<const CReplicatedEntity> pRepEnt)
{
	return false;
}

void CReplicationView::SendStowRequest(EntityId entityId, SStowRequest&& request)
{
}

void CReplicationView::SendBuryRequest(EntityId entityId)
{
}

void CReplicationView::SendBindIndependentlyStreamableEntityToPlayer(EntityId entityId, EntityId playerId)
{
}

void CReplicationView::SendUnbindIndependentlyStreamableEntityFromPlayer(EntityId entityId, EntityId playerId)
{
}

void CReplicationView::OnExternalEntityRemoval(const eastl::span<CigPODWeakPtr<const CReplicatedEntity>>& entities)
{
	if (!entities.empty() && CNetwork::Get()->GetGlobalLock().IsHoldingWriteLock())
	{
	}
}

void CReplicationView::NetDumpView(unsigned int flags, const eastl::span<EntityId>& filterEntityIds) const
{
	CryLogAlways("==========================================================================");
	CryLogAlways("[NetDumpObjectView] Start");

	std::set<EntityId> entityIds;
	if (!filterEntityIds.empty())
	{
		for (const EntityId& id : filterEntityIds)
		{
			entityIds.insert(id);
		}
	}
	else
	{
		for (TRepEntViewPtrList::const_iterator it = m_repEntViewPtrList.begin(); it != m_repEntViewPtrList.end(); ++it)
		{
			if (it->second.IsValid())
			{
				entityIds.insert(it->second->GetReplicatedEntity()->GetEntityId());
			}
		}
	}

	CryLogAlways("      Name:             %s", m_name.c_str());
	CryLogAlways("==========================================================================");

	unsigned int numEntities = 0;
	unsigned int numNoStateEntity = 0;

	for (const EntityId& entityId : entityIds)
	{
		CigPODWeakPtr<CReplicatedEntityView> pRepEntView = GetReplicatedEntityView(entityId);
		if (pRepEntView.IsValid())
		{
			++numEntities;
			CigPODWeakPtr<const CReplicatedEntity> pRepEnt = pRepEntView->GetReplicatedEntity();
			if (pRepEnt.IsValid())
			{
				CryStackStringT<char, 512> info = pRepEnt->FormatEntityInfoAsString();
				if ((flags & 2) != 0)
				{
					CryStackStringT<char, 512> bindStateStr;
					bindStateStr.Format(" bindState=%-9s", g_bindStateNames[static_cast<size_t>(pRepEntView->GetBindState())]);
					info += bindStateStr;
				}
				CryLogAlways("%s", info.c_str());
			}
			else
			{
				++numNoStateEntity;
			}
		}
	}

	CryLogAlways("==========================================================================");
	if ((flags & 8) != 0)
	{
		CryLogAlways("Num Entity:     %6u", numEntities);
		if ((flags & 1) != 0)
		{
			CryLogAlways("No StateEntity: %6u", numNoStateEntity);
		}
		CryLogAlways("Total bound:    %6zu", entityIds.size());
		CryLogAlways("==========================================================================");
	}
	CryLogAlways("[NetDumpObjectView] End");
	CryLogAlways("==========================================================================");
}

void CReplicationView::NetDumpSerializedVariableStats(const eastl::span<EntityId>& filterEntityIds) const
{
	CryLogAlways("==========================================================================");
	CryLogAlways("      View Name:             %s", m_name.c_str());
	CryLogAlways("==========================================================================");

	std::vector<EntityId, TempAllocator<EntityId>> entities;
	if (!filterEntityIds.empty())
	{
		for (const EntityId& entityId : filterEntityIds)
		{
			if (m_repEntViewPtrList.find(entityId) != m_repEntViewPtrList.end())
			{
				entities.push_back(entityId);
			}
		}
	}
	else
	{
		entities.reserve(m_repEntViewPtrList.size());
		for (TRepEntViewPtrList::const_iterator it = m_repEntViewPtrList.begin(); it != m_repEntViewPtrList.end(); ++it)
		{
			if (it->second.IsValid())
			{
				entities.push_back(it->first);
			}
		}
	}

	m_pReplicationModel->NetDumpSerializedVariableStats(eastl::span<EntityId>(entities.data(), entities.size()));
}

void CReplicationView::NetDumpReplicatedEntityClassTotals() const
{
	CryLogAlways("==========================================================================");
	CryLogAlways("[NetDumpEntityClassTotals] Start");
	CryLogAlways("      Name:             %s", m_name.c_str());
	CryLogAlways("==========================================================================");

	std::map<const char*, unsigned int, std::less<const char*>, TempAllocator<std::pair<const char* const, unsigned int>>> classCounts;
	unsigned int totalEntities = 0;

	for (TRepEntViewPtrList::const_iterator it = m_repEntViewPtrList.begin(); it != m_repEntViewPtrList.end(); ++it)
	{
		if (it->second.IsValid())
		{
			++totalEntities;
			const char* className = "<Unknown Class>";
			CigPODWeakPtr<const CReplicatedEntity> pRepEnt = it->second->GetReplicatedEntity();
			if (pRepEnt.IsValid())
			{
				className = pRepEnt->GetClass()->GetName();
			}
			++classCounts[className];
		}
	}

	std::vector<std::pair<const char*, unsigned int>, TempAllocator<std::pair<const char*, unsigned int>>> sortedCounts;
	sortedCounts.reserve(classCounts.size());
	for (const std::pair<const char* const, unsigned int>& entry : classCounts)
	{
		sortedCounts.push_back(entry);
	}

	std::sort(
		sortedCounts.begin(),
		sortedCounts.end(),
		[](const std::pair<const char*, unsigned int>& lhs, const std::pair<const char*, unsigned int>& rhs) -> bool
		{
			return lhs.second > rhs.second;
		});

	for (const std::pair<const char*, unsigned int>& entry : sortedCounts)
	{
		CryLogAlways("  %5u of class %s", entry.second, entry.first);
	}

	CryLogAlways("==========================================================================");
	CryLogAlways("[NetDumpEntityClassTotals] End");
	CryLogAlways("==========================================================================");
}

void CReplicationView::SendRemoteMethodCall(CigPODWeakPtr<const CReplicatedEntity> pRepEnt, const SRemoteMethodCall& call, SNetworkNodeId nodeId)
{
}

void CReplicationView::SendRemoteMethodCall(CigPODWeakPtr<const CReplicatedEntity> pRepEnt, const SRemoteMethodCall& call)
{
}

void CReplicationView::SendRemoteMethodCallResponse(CigPODWeakPtr<const CReplicatedEntity> pRepEnt, const SRemoteMethodCall& call, SNetworkNodeId nodeId)
{
}

void CReplicationView::SendTokenRequest(CigPODWeakPtr<const CReplicatedEntity> pRepEnt, const STokenRequestParams& params)
{
}

void CReplicationView::SendTokenRelease(CigPODWeakPtr<const CReplicatedEntity> pRepEnt, uint16_t tokenId)
{
}

void CReplicationView::SendTokenEvent(CigPODWeakPtr<const CReplicatedEntity> pRepEnt, const STokenEventParams& params)
{
}

void CReplicationView::SendEntityLayoutChange(CigPODWeakPtr<const CReplicatedEntity> pRepEnt)
{
}

void CReplicationView::SendEntityLayoutConfirmed(CigPODWeakPtr<const CReplicatedEntity> pRepEnt)
{
}

void CReplicationView::SendEntityLayoutFinal(CigPODWeakPtr<const CReplicatedEntity> pRepEnt)
{
}

void CReplicationView::SendEntityLayoutMismatch(CigPODWeakPtr<const CReplicatedEntity> pRepEnt)
{
}

void CReplicationView::SendEntityLayoutCompareAndDisconnect(CigPODWeakPtr<const CReplicatedEntity> pRepEnt)
{
}

void CReplicationView::OnEntityAuthorityEstablished(CigPODWeakPtr<const CReplicatedEntity> pRepEnt)
{
}

void CReplicationView::SendPlayerInstanceId(EntityId playerEntityId, EPlayerInstanceSlot slot, EntityId instanceId)
{
}

void CReplicationView::RequestViewSyncForEntity(CigPODWeakPtr<const CReplicatedEntity> pRepEnt, uint16_t flags)
{
}

void CReplicationView::SendTeleportEntity(const SEntityTeleportParams& params)
{
}

void CReplicationView::SendTeleportCompleteNotification(SEntityTeleportResult&& result)
{
}

bool CReplicationView::IsLocalStateAtOrBeyond(EContextViewState state) const
{
	return m_localState >= state;
}

void CReplicationView::SendStreamingBubbleCreate(const SActiveStreamingBubble& bubble)
{
}

void CReplicationView::SendStreamingBubbleUpdate(const SActiveStreamingBubble& bubble)
{
}

void CReplicationView::SendStreamingBubbleRemove(const CryGUID& bubbleId)
{
}

void CReplicationView::SendUpdateBubbleCreate(const SActiveStreamingBubble& bubble)
{
}

void CReplicationView::SendUpdateBubbleRemove(const CryGUID& bubbleId)
{
}

void CReplicationView::SendLocationResolutionRequest(const SSpawnResolutionRequest& request)
{
}

void CReplicationView::SendLocationResolutionCancellation(const CryGUID& requestId)
{
}

void CReplicationView::SendLocationResolutionResult(const CryGUID& requestId, SSpawnResolutionResult&& result)
{
}

void CReplicationView::SendBlockGameSimulationPause()
{
}

void CReplicationView::SendBlockGameSimulationResume()
{
}

void CReplicationView::NotifyModelOfStateChange(EContextViewState state)
{
	CRY_ASSERT(state < eCVS_NUM_STATES);
	if (m_localState < state || m_localState == eCVS_Initial)
	{
		m_localState = state;
		if (m_pReplicationModel != nullptr)
		{
			m_pReplicationModel->ChangeSubscription(shared_from_this(), GetReplicationViewEvents());
		}
	}
}

CigPODWeakPtr<CReplicatedEntityView> CReplicationView::CreateEntityView(CigPODWeakPtr<const CReplicatedEntity> pRepEnt)
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

	const STraceId traceId = (m_pEstablisher != nullptr) ? m_pEstablisher->GetCurrentTraceId() : STraceScope::GetTraceId();
	bool pushedTrace = false;
	for (size_t i = 0; i < sizeof(traceId.uTraceId); ++i)
	{
		if (traceId.uTraceId[i] != 0)
		{
			STraceScope::Push(traceId);
			pushedTrace = true;
			break;
		}
	}

	CReplicatedEntityView* pRawView = new CReplicatedEntityView(this, pRepEnt);
	CigPODWeakPtr<CReplicatedEntityView> pNewView = CigPODWeakPtr<CReplicatedEntityView>::make_from_this(pRawView);

	std::pair<TRepEntViewPtrList::iterator, bool> insertResult = m_repEntViewPtrList.try_emplace(pRepEnt->GetEntityId(), pNewView);
	if (!insertResult.second)
	{
		CigPODWeakPtr<CReplicatedEntityView> pExistingView = insertResult.first->second;
		const SReplicatedEntityLookupId existingLookupId = (pExistingView.IsValid() && pExistingView->GetReplicatedEntity().IsValid())
			? pExistingView->GetReplicatedEntity()->GetLookupId()
			: SReplicatedEntityLookupId::INVALID_LOOKUPID;
		const SReplicatedEntityLookupId newLookupId = pRepEnt.IsValid()
			? pRepEnt->GetLookupId()
			: SReplicatedEntityLookupId::INVALID_LOOKUPID;

		CryStackStringT<char, 512> nodeIdStr;
		GetRemoteNetworkNodeId().guid.ToString(nodeIdStr);

		cigTrace(
			static_cast<ESeverity>(3),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(52) },
			"Duplicate Entity View Create",
			"ViewName=\"$$\" connection={$$, $$} node_id=$$ playerGEID=$$ existingEntityId=$$, existingLookupId={$$, $$}, existingClassName=\"$$\", existingClassCrc=$$ newEntityId=$$, newLookupId={$$, $$}, newClassName=\"$$\", newClassCrc=$$",
			cigTraceFld_text<cigTraceFldDef_Name>(m_name.c_str()),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.GetIndex()),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.GetSalt()),
			cigTraceFld_cryGuid<cigTraceFldDef_NetworkNodeId>(GetRemoteNetworkNodeId().guid),
			cigTraceFld_entityId<cigTraceFldDef_PlayerId>(GetClientPlayerEntityId()),
			cigTraceFld_entityId<cigTraceFldDef_EntityId>(pExistingView->GetReplicatedEntity()->GetEntityId()),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(existingLookupId.GetIndex()),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(existingLookupId.GetSalt()),
			cigTraceFld_text<cigTraceFldDef_Text>(pExistingView->GetReplicatedEntity().IsValid() ? pExistingView->GetReplicatedEntity()->GetClass()->GetName() : "<No Replicated Entity>"),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(pExistingView->GetReplicatedEntity().IsValid() ? pExistingView->GetReplicatedEntity()->GetEntityClassCRC() : 0),
			cigTraceFld_entityId<cigTraceFldDef_EntityId>(pRepEnt->GetEntityId()),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(newLookupId.GetIndex()),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(newLookupId.GetSalt()),
			cigTraceFld_text<cigTraceFldDef_Text>(pRepEnt.IsValid() ? pRepEnt->GetClass()->GetName() : "<No Replicated Entity>"),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(pRepEnt.IsValid() ? pRepEnt->GetEntityClassCRC() : 0));

		delete pNewView.Get();

		if (pushedTrace)
		{
			STraceScope::Pop();
		}
		return CigPODWeakPtr<CReplicatedEntityView>();
	}

	if (!pRepEnt->IsUnstreamable())
	{
		++m_streamablesBoundCount;
	}

	if (CNetCVars::Get().net_debug_network_spawn_batch > 1)
	{
		const SReplicatedEntityLookupId lookupId = pRepEnt.IsValid()
			? pRepEnt->GetLookupId()
			: SReplicatedEntityLookupId::INVALID_LOOKUPID;

		cigTrace(
			static_cast<ESeverity>(7),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(52) },
			"Entity View Create",
			"entityId=$$, lookupId={$$, $$}, className=\"$$\", classCrc=$$ ViewName=\"$$\" connection={$$, $$} node_id=$$ playerGEID=$$",
			cigTraceFld_entityId<cigTraceFldDef_EntityId>(pRepEnt->GetEntityId()),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(lookupId.GetIndex()),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(lookupId.GetSalt()),
			cigTraceFld_text<cigTraceFldDef_Text>(pRepEnt.IsValid() ? pRepEnt->GetClass()->GetName() : "<No Replicated Entity>"),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(pRepEnt.IsValid() ? pRepEnt->GetEntityClassCRC() : 0),
			cigTraceFld_text<cigTraceFldDef_Name>(m_name.c_str()),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.GetIndex()),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.GetSalt()),
			cigTraceFld_cryGuid<cigTraceFldDef_NetworkNodeId>(GetRemoteNetworkNodeId().guid),
			cigTraceFld_entityId<cigTraceFldDef_PlayerId>(GetClientPlayerEntityId()));
	}

	if (pushedTrace)
	{
		STraceScope::Pop();
	}

	return pNewView;
}

void CReplicationView::DestroyEntityView(CigPODWeakPtr<CReplicatedEntityView> pRepEntView)
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

	if (!pRepEntView.IsValid())
	{
		return;
	}

	CigPODWeakPtr<const CReplicatedEntity> pRepEnt = pRepEntView->GetReplicatedEntity();
	TRepEntViewPtrList::iterator it = m_repEntViewPtrList.find(pRepEnt->GetEntityId());
	if (it != m_repEntViewPtrList.end() && it->second == pRepEntView)
	{
		m_repEntViewPtrList.erase(it);
	}

	if (CNetCVars::Get().net_debug_network_spawn_batch > 1)
	{
		const STraceId traceId = (m_pEstablisher != nullptr) ? m_pEstablisher->GetCurrentTraceId() : STraceScope::GetTraceId();
		bool pushedTrace = false;
		for (size_t i = 0; i < sizeof(traceId.uTraceId); ++i)
		{
			if (traceId.uTraceId[i] != 0)
			{
				STraceScope::Push(traceId);
				pushedTrace = true;
				break;
			}
		}

		const SReplicatedEntityLookupId lookupId = pRepEnt.IsValid()
			? pRepEnt->GetLookupId()
			: SReplicatedEntityLookupId::INVALID_LOOKUPID;

		cigTrace(
			static_cast<ESeverity>(7),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(52) },
			"Entity View Destroy",
			"ViewName=\"$$\" connection={$$, $$} node_id=$$ playerGEID=$$ entityId=$$, lookupId={$$, $$}, className=\"$$\", classCrc=$$",
			cigTraceFld_text<cigTraceFldDef_Name>(m_name.c_str()),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.GetIndex()),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.GetSalt()),
			cigTraceFld_cryGuid<cigTraceFldDef_NetworkNodeId>(GetRemoteNetworkNodeId().guid),
			cigTraceFld_entityId<cigTraceFldDef_PlayerId>(GetClientPlayerEntityId()),
			cigTraceFld_entityId<cigTraceFldDef_EntityId>(pRepEnt->GetEntityId()),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(lookupId.GetIndex()),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(lookupId.GetSalt()),
			cigTraceFld_text<cigTraceFldDef_Text>(pRepEnt.IsValid() ? pRepEnt->GetClass()->GetName() : "<No Replicated Entity>"),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(pRepEnt.IsValid() ? pRepEnt->GetEntityClassCRC() : 0));

		if (pushedTrace)
		{
			STraceScope::Pop();
		}
	}

	if (!pRepEnt->IsUnstreamable())
	{
		--m_streamablesBoundCount;
	}

	delete pRepEntView.Get();
}
