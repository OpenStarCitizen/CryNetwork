#include "StdAfx.h"
#include "ReplicationViewAsyncSpawns.h"

#include <utility>

#include "NetCVars.h"
#include "Network.h"
#include "Replication/IReplicationModel.h"
#include "Replication/ReplicatedEntity.h"
#include "Replication/ReplicatedEntityLookupId.h"
#include "Replication/ReplicatedEntityStreamingMetrics.h"
#include "Replication/ReplicatedEntityView.h"
#include "Serialized/SerializedStream.h"

namespace
{
	const unsigned int g_asyncSpawnsReplicatedViewEvents[eCVS_NUM_STATES] =
	{
		0,
		0,
		0,
		0,
		eRVE_UnstreamableBinds,
		eRVE_UnstreamableBinds,
		eRVE_UnstreamableBinds | eRVE_StreamableBinds,
		eRVE_UnstreamableBinds | eRVE_StreamableBinds,
		eRVE_UnstreamableBinds | eRVE_StreamableBinds | eRVE_ViewSync | eRVE_RemoteMethodsAndTokens | eRVE_IndependentlyStreamables,
		eRVE_UnstreamableBinds | eRVE_StreamableBinds | eRVE_ViewSync | eRVE_RemoteMethodsAndTokens | eRVE_IndependentlyStreamables,
		eRVE_UnstreamableBinds | eRVE_StreamableBinds | eRVE_ViewSync | eRVE_RemoteMethodsAndTokens | eRVE_IndependentlyStreamables,
		eRVE_UnstreamableBinds | eRVE_StreamableBinds | eRVE_ViewSync | eRVE_RemoteMethodsAndTokens | eRVE_IndependentlyStreamables,
		eRVE_UnstreamableBinds | eRVE_StreamableBinds | eRVE_ViewSync | eRVE_RemoteMethodsAndTokens | eRVE_IndependentlyStreamables,
		eRVE_UnstreamableBinds | eRVE_StreamableBinds | eRVE_ViewSync | eRVE_RemoteMethodsAndTokens | eRVE_IndependentlyStreamables,
		eRVE_UnstreamableBinds | eRVE_StreamableBinds | eRVE_ViewSync | eRVE_RemoteMethodsAndTokens | eRVE_IndependentlyStreamables,
		eRVE_UnstreamableBinds | eRVE_StreamableBinds | eRVE_ViewSync | eRVE_RemoteMethodsAndTokens | eRVE_IndependentlyStreamables,
		eRVE_UnstreamableBinds | eRVE_StreamableBinds | eRVE_ViewSync | eRVE_RemoteMethodsAndTokens | eRVE_IndependentlyStreamables,
		0
	};
}

CReplicationViewAsyncSpawns::CReplicationViewAsyncSpawns(CryStringT<char>&& name, IReplicationModel* pReplicationModel, SConnectionId connectionId)
	: CReplicationView(std::move(name), pReplicationModel, std::move(connectionId))
	, m_nextBatchId(1)
	, m_nextAuthorityBatchId(1)
	, m_sendingBindBatches()
	, m_receivingBindBatches()
	, m_receivingUnbindBatches()
	, m_receivingAuthorityBatches()
	, m_repEntViewsHoldingTokens()
{
}

void CReplicationViewAsyncSpawns::ClearAllState()
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

	if (m_pReplicationModel != nullptr)
	{
		const SConnectionId connectionId = GetConnectionId();

		for (std::unordered_map<unsigned int, std::shared_ptr<SBindBatchData>>::const_iterator it = m_receivingBindBatches.m_receiving.begin(); it != m_receivingBindBatches.m_receiving.end(); ++it)
		{
			m_pReplicationModel->OnBindBatchCancel(it->first, connectionId);
		}
		m_receivingBindBatches.m_receiving.clear();

		for (std::unordered_map<unsigned int, std::shared_ptr<SBindBatchData>>::const_iterator it = m_receivingBindBatches.m_waitAsyncSpawns.begin(); it != m_receivingBindBatches.m_waitAsyncSpawns.end(); ++it)
		{
			m_pReplicationModel->OnBindBatchCancel(it->first, connectionId);
		}
		m_receivingBindBatches.m_waitAsyncSpawns.clear();

		for (std::unordered_map<unsigned int, std::shared_ptr<SBindBatchData>>::const_iterator it = m_receivingBindBatches.m_deferPostSpawnSnapshot.begin(); it != m_receivingBindBatches.m_deferPostSpawnSnapshot.end(); ++it)
		{
			m_pReplicationModel->OnBindBatchCancel(it->first, connectionId);
		}
		m_receivingBindBatches.m_deferPostSpawnSnapshot.clear();

		m_receivingUnbindBatches.clear();

		for (cig::phmap_adapter::flat_hash_set<CigPODWeakPtr<CReplicatedEntityView>, SReplicatedEntityViewWeakPtrHash, cig::equal_to<CigPODWeakPtr<CReplicatedEntityView>>, eastl::allocator>::const_iterator it = m_repEntViewsHoldingTokens.begin(); it != m_repEntViewsHoldingTokens.end(); ++it)
		{
			CigPODWeakPtr<CReplicatedEntityView> pRepEntView = *it;
			if (pRepEntView.IsValid())
			{
				CRY_ASSERT(pRepEntView->IsHoldingTokens());
				m_pReplicationModel->OnTokensAbandoned(this, pRepEntView->GetReplicatedEntity());
				pRepEntView->ClearHoldingTokens();
			}
		}
		m_repEntViewsHoldingTokens.clear();

		if (GetRemoteHostType() == EHostType::GameServer)
		{
			SEngineConfigServerMesh& serverMeshConfig = gEnv->pStartupConfig->GetConfig<SEngineConfigServerMesh>();
			if (serverMeshConfig.crashRecoveryEnabled == 0)
			{
				SDisconnectionInfo info(30026, "%s", "Remote server disconnected with crash recovery disabled. Hybrid service will quit");
				gEnv->pSystem->NotifyNetworkDisconnect(info, false);
			}
		}

		for (TRepEntViewPtrList::const_iterator it = m_repEntViewPtrList.begin(); it != m_repEntViewPtrList.end(); ++it)
		{
			CigPODWeakPtr<CReplicatedEntityView> pRepEntView = it->second;
			if (pRepEntView.IsValid())
			{
				CigPODWeakPtr<const CReplicatedEntity> pRepEnt = pRepEntView->GetReplicatedEntity();
				if (pRepEnt.IsValid() && pRepEnt->HasAuthoritativeHost() && pRepEnt->GetAuthoritativeView().get() == this)
				{
					m_pReplicationModel->OnAuthoritativeViewRemoved(pRepEnt);
				}
			}
		}
	}

	CRY_ASSERT_MESSAGE(
		m_receivingBindBatches.m_receiving.empty()
		&& m_receivingBindBatches.m_waitAsyncSpawns.empty()
		&& m_receivingBindBatches.m_deferPostSpawnSnapshot.empty()
		&& m_receivingUnbindBatches.empty(),
		"%s called while m_pReplicationModel is null but bind/unbind batch lists aren't empty",
		__FUNCTION__);

	CReplicationView::ClearAllState();
}

unsigned int CReplicationViewAsyncSpawns::GetReplicationViewEvents(EContextViewState state) const
{
	CRY_ASSERT(state < eCVS_NUM_STATES);
	return g_asyncSpawnsReplicatedViewEvents[state];
}

unsigned int CReplicationViewAsyncSpawns::GetReplicationViewEvents() const
{
	return GetReplicationViewEvents(m_localState);
}

void CReplicationViewAsyncSpawns::OnEntityAuthorityEstablished(CigPODWeakPtr<const CReplicatedEntity> pRepEnt)
{
	CigPODWeakPtr<CReplicatedEntityView> pRepEntView = GetReplicatedEntityView(pRepEnt);
	if (!pRepEntView.IsValid())
	{
		return;
	}

	std::shared_ptr<SBindBatchData> pBlockedBatch = pRepEntView->GetBlockedBindBatch().lock();
	if (pBlockedBatch == nullptr)
	{
		return;
	}

	if (!pRepEnt->HasFinalLayout())
	{
		const SReplicatedEntityLookupId lookupId = pRepEnt->GetLookupId();
		cigTrace(
			static_cast<ESeverity>(2),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(49) },
			"Non-Final Authority Assignment",
			"Authority Assigned on Entity without final layout entityId=$$, lookupId={$$, $$}, className=\"$$\", classCrc=$$",
			cigTraceFld_entityId<cigTraceFldDef_EntityId>(pRepEnt->GetEntityId()),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(lookupId.GetIndex()),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(lookupId.GetSalt()),
			cigTraceFld_text<cigTraceFldDef_Text>(pRepEnt->GetClass()->GetName()),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(pRepEnt->GetEntityClassCRC()));
	}

	CRY_ASSERT(!pRepEntView->IsEnabled());
	CRY_ASSERT(pBlockedBatch->m_numReplicatedEntitiesNotReady > 0);
	--pBlockedBatch->m_numReplicatedEntitiesNotReady;

	pRepEntView->SetBlockedBindBatch(std::weak_ptr<SBindBatchData>());

	if (pBlockedBatch->m_numReplicatedEntitiesNotReady == 0)
	{
		std::unordered_map<unsigned int, std::shared_ptr<SBindBatchData>>::iterator it = m_sendingBindBatches.m_deferPostSpawnSnapshot.find(pBlockedBatch->m_batchId);
		if (it != m_sendingBindBatches.m_deferPostSpawnSnapshot.end())
		{
			pBlockedBatch->m_state = SBindBatchData::eSendPostSpawnSnapshot;
			m_sendingBindBatches.m_sendPostSpawnSnapshot.push_back(pBlockedBatch);
			m_sendingBindBatches.m_deferPostSpawnSnapshot.erase(it);
		}
	}
}

bool CReplicationViewAsyncSpawns::Bind(const std::vector<eastl::span<CigPODWeakPtr<const CReplicatedEntity>>, TempAllocator<eastl::span<CigPODWeakPtr<const CReplicatedEntity>>>>& batches)
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

	if (IsDying() || batches.empty())
	{
		return false;
	}

	const unsigned int batchId = m_nextBatchId++;
	std::shared_ptr<SBindBatchData> pBatchData = std::make_shared<SBindBatchData>();
	pBatchData->m_batchId = batchId;

	for (const eastl::span<CigPODWeakPtr<const CReplicatedEntity>>& span : batches)
	{
		for (const CigPODWeakPtr<const CReplicatedEntity>& pRepEnt : span)
		{
			if (!pRepEnt.IsValid())
			{
				continue;
			}

			if (!((m_localState >= eCVS_ReplicateStreamables) || (pRepEnt->IsIndependentlyStreamable() || pRepEnt->IsUnstreamable())))
			{
				CryStackStringT<char, 512> nodeIdStr;
				GetRemoteNetworkNodeId().guid.ToString(nodeIdStr);
				CRY_ASSERT_MESSAGE(
					false,
					"Should only bind streamables after or during eCVS_ReplicateStreamables localState=%u entityId=%llu entityClass=\"%s\" entityClassCRC=%u ViewName=\"%s\" connection={%u, %u} node_id=\"%s\" playerGEID=%llu",
					static_cast<unsigned int>(m_localState),
					pRepEnt->GetEntityId().GetValue(),
					pRepEnt->GetClass()->GetName(),
					pRepEnt->GetEntityClassCRC(),
					m_name.c_str(),
					m_connectionId.GetIndex(),
					m_connectionId.GetSalt(),
					nodeIdStr.c_str(),
					GetClientPlayerEntityId().GetValue());
			}

			CigPODWeakPtr<CReplicatedEntityView> pRepEntView = CreateEntityView(pRepEnt);
			if (pRepEntView.IsValid())
			{
				CReplicatedEntityStreamingMetrics::Get().OnReplicatedEntityBind(pRepEnt, GetRemoteHostType());

				if (!pRepEntView->IsEnabled() && ShouldBlockBindBatch(*pRepEntView.Get()))
				{
					pRepEntView->SetBlockedBindBatch(pBatchData);
					++pBatchData->m_numReplicatedEntitiesNotReady;
				}

				pBatchData->m_replicatedEntityViewList.push_back(pRepEntView);
			}
		}
	}

	if (pBatchData->m_replicatedEntityViewList.empty())
	{
		return true;
	}

	pBatchData->m_state = SBindBatchData::eWaitAsyncSpawns;
	m_sendingBindBatches.m_waitAsyncSpawns.try_emplace(batchId, pBatchData);

	return true;
}

bool CReplicationViewAsyncSpawns::Unbind(const std::vector<eastl::span<CigPODWeakPtr<const CReplicatedEntity>>, TempAllocator<eastl::span<CigPODWeakPtr<const CReplicatedEntity>>>>& batches)
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

	if (IsDying() || batches.empty())
	{
		return false;
	}

	for (const eastl::span<CigPODWeakPtr<const CReplicatedEntity>>& span : batches)
	{
		for (const CigPODWeakPtr<const CReplicatedEntity>& pRepEnt : span)
		{
			CigPODWeakPtr<CReplicatedEntityView> pRepEntView = pRepEnt.IsValid() ? GetReplicatedEntityView(pRepEnt->GetEntityId()) : CigPODWeakPtr<CReplicatedEntityView>();
			CRY_ASSERT(static_cast<bool>(pRepEntView) == pRepEnt->TestBoundToView(GetConnectionId()));

			if (pRepEntView.IsValid())
			{
				if (pRepEntView->IsHoldingTokens())
				{
					m_pReplicationModel->OnTokensAbandoned(this, pRepEnt);
					m_repEntViewsHoldingTokens.erase(pRepEntView);
					pRepEntView->ClearHoldingTokens();
				}

				std::shared_ptr<SBindBatchData> pBlockedBatch = pRepEntView->GetBlockedBindBatch().lock();
				CReplicatedEntityStreamingMetrics::Get().OnReplicatedEntityUnbind(pRepEnt, GetRemoteHostType());
				DestroyEntityView(pRepEntView);

				if (pBlockedBatch != nullptr)
				{
					CRY_ASSERT(pBlockedBatch->m_numReplicatedEntitiesNotReady > 0);
					--pBlockedBatch->m_numReplicatedEntitiesNotReady;

					if (pBlockedBatch->m_state == SBindBatchData::eDeferPostSpawnSnapshot && pBlockedBatch->m_numReplicatedEntitiesNotReady == 0)
					{
						std::unordered_map<unsigned int, std::shared_ptr<SBindBatchData>>::iterator it = m_sendingBindBatches.m_deferPostSpawnSnapshot.find(pBlockedBatch->m_batchId);
						CRY_ASSERT(it != m_sendingBindBatches.m_deferPostSpawnSnapshot.end());
						pBlockedBatch->m_state = SBindBatchData::eSendPostSpawnSnapshot;
						m_sendingBindBatches.m_sendPostSpawnSnapshot.push_back(std::move(it->second));
						ScheduleWriteMessages();
						m_sendingBindBatches.m_deferPostSpawnSnapshot.erase(it);
					}
				}
			}
		}
	}

	return true;
}

bool CReplicationViewAsyncSpawns::BindBatchAsyncSpawnsCompleted(unsigned int batchId)
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

	std::unordered_map<unsigned int, std::shared_ptr<SBindBatchData>>::iterator it = m_receivingBindBatches.m_waitAsyncSpawns.find(batchId);
	if (it == m_receivingBindBatches.m_waitAsyncSpawns.end())
	{
		return false;
	}

	std::shared_ptr<SBindBatchData> pBatchData = std::move(it->second);
	m_receivingBindBatches.m_waitAsyncSpawns.erase(it);

	if (pBatchData->m_numReplicatedEntitiesNotReady > 0)
	{
		pBatchData->m_state = SBindBatchData::eDeferPostSpawnSnapshot;
		m_receivingBindBatches.m_deferPostSpawnSnapshot.try_emplace(batchId, std::move(pBatchData));
	}
	else
	{
		m_pReplicationModel->RecvBindBatchEnd(batchId, GetConnectionId());
	}

	return true;
}

CigOptionalErrorResult<SDisconnectionInfo> CReplicationViewAsyncSpawns::SendPostSpawnSnapshots(const std::shared_ptr<SBindBatchData>& pBatchData)
{
	CRY_ASSERT(pBatchData->m_state == SBindBatchData::eSendPostSpawnSnapshot);
	CRY_ASSERT_MESSAGE(
		pBatchData->m_numReplicatedEntitiesNotReady == 0,
		"Batch bind is blocked from sending post spawn snapshots - batchId=%u, connection={%u, %u}",
		pBatchData->m_batchId,
		m_connectionId.GetIndex(),
		m_connectionId.GetSalt());

	for (const CigPODWeakPtr<CReplicatedEntityView>& pRepEntView : pBatchData->m_replicatedEntityViewList)
	{
		if (pRepEntView.IsValid())
		{
			const CigPODWeakPtr<const CReplicatedEntity> pRepEnt = pRepEntView->GetReplicatedEntity();
			const char* streamType = pRepEntView->HasModifier(CReplicatedEntityView::EReplicatedEntityViewModifiers::IndependentBind)
				? "Independent"
				: ((pRepEnt.IsValid() && pRepEnt->HasFlags(ENTITY_FLAG_NOT_STREAMABLE)) ? "Unstreamable" : "Streamable");
			const char* entityClass = pRepEnt.IsValid() ? pRepEnt->GetClass()->GetName() : "<No Replicated Entity>";
			CryStackStringT<char, 512> nodeIdStr;
			GetRemoteNetworkNodeId().guid.ToString(nodeIdStr);

			CRY_ASSERT_MESSAGE(
				pRepEntView->GetBlockedBindBatch().expired(),
				"entity view should block the batch from sending post spawn snapshots - batchId=%u entityId=%llu entityClass=\"%s\" streamType=\"%s\" ViewName=\"%s\" connection={%u, %u} node_id=\"%s\" playerGEID=%llu",
				pBatchData->m_batchId,
				pRepEntView->GetEntityId().GetValue(),
				entityClass,
				streamType,
				m_name.c_str(),
				m_connectionId.GetIndex(),
				m_connectionId.GetSalt(),
				nodeIdStr.c_str(),
				GetClientPlayerEntityId().GetValue());

			CRY_ASSERT_MESSAGE(
				!pRepEntView->IsEnabled(),
				"entity view is already enabled - batchId=%u entityId=%llu entityClass=\"%s\" streamType=\"%s\" ViewName=\"%s\" connection={%u, %u} node_id=\"%s\" playerGEID=%llu",
				pBatchData->m_batchId,
				pRepEntView->GetEntityId().GetValue(),
				entityClass,
				streamType,
				m_name.c_str(),
				m_connectionId.GetIndex(),
				m_connectionId.GetSalt(),
				nodeIdStr.c_str(),
				GetClientPlayerEntityId().GetValue());

			CRY_ASSERT_MESSAGE(
				!ShouldBlockBindBatch(*pRepEntView.Get()),
				"entity view is not ready to send post spawn snapshot - batchId=%u entityId=%llu entityClass=\"%s\" streamType=\"%s\" ViewName=\"%s\" connection={%u, %u} node_id=\"%s\" playerGEID=%llu",
				pBatchData->m_batchId,
				pRepEntView->GetEntityId().GetValue(),
				entityClass,
				streamType,
				m_name.c_str(),
				m_connectionId.GetIndex(),
				m_connectionId.GetSalt(),
				nodeIdStr.c_str(),
				GetClientPlayerEntityId().GetValue());

			pRepEntView->SetBindState(CReplicatedEntityView::EBindState::Bound);

			if (pRepEnt.IsValid() && pRepEnt->HasFlags(ENTITY_FLAG_PLAYER))
			{
				if (GetRemoteHostType() == EHostType::GameServer || GetClientPlayerEntityId() == pRepEnt->GetEntityId())
				{
					const CigPODWeakPtr<const CReplicatedEntity> pParentRepEnt = pRepEnt->GetParent();
					const EntityId parentEntityId = pParentRepEnt.IsValid() ? pParentRepEnt->GetEntityId() : pRepEnt->GetParentId();

					cigTrace(
						static_cast<ESeverity>(5),
						{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(52), static_cast<ETraceTag>(129), static_cast<ETraceTag>(151) },
						"Send Post Spawn Snapshots Player",
						"Send Post Spawn Snapshots enabled player in batch $$ ViewName=\"$$\" connection={$$, $$} node_id=$$ playerGEID=$$  entityId=$$, className=\"$$\", classCrc=$$, attachmentType=$$, flags=$$, parentEntityId=$$",
						cigTraceFld_ulong<cigTraceFldDef_UInt>(pBatchData->m_batchId),
						cigTraceFld_text<cigTraceFldDef_Name>(m_name.c_str()),
						cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.GetIndex()),
						cigTraceFld_ulong<cigTraceFldDef_UInt>(m_connectionId.GetSalt()),
						cigTraceFld_cryGuid<cigTraceFldDef_NetworkNodeId>(GetRemoteNetworkNodeId().guid),
						cigTraceFld_entityId<cigTraceFldDef_PlayerId>(GetClientPlayerEntityId()),
						cigTraceFld_entityId<cigTraceFldDef_EntityId>(pRepEnt->GetEntityId()),
						cigTraceFld_text<cigTraceFldDef_Text>(pRepEnt->GetClass()->GetName()),
						cigTraceFld_ulong<cigTraceFldDef_UInt>(pRepEnt->GetEntityClassCRC()),
						cigTraceFld_ulong<cigTraceFldDef_UInt>(pRepEnt->GetParentAttachId()),
						cigTraceFld_ulong<cigTraceFldDef_UInt>(pRepEnt->GetFlags(), "Flags"),
						cigTraceFld_entityId<cigTraceFldDef_EntityId>(parentEntityId));
				}
			}
		}
	}

	return CigOptionalErrorResult<SDisconnectionInfo>::MakeSuccess();
}

CigOptionalErrorResult<SDisconnectionInfo> CReplicationViewAsyncSpawns::WriteMessages()
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

	for (std::vector<std::shared_ptr<SBindBatchData>>::const_iterator it = m_sendingBindBatches.m_sendPostSpawnSnapshot.begin(); it != m_sendingBindBatches.m_sendPostSpawnSnapshot.end(); ++it)
	{
		CigOptionalErrorResult<SDisconnectionInfo> result = SendPostSpawnSnapshots(*it);
		if (!result)
		{
			return result;
		}
	}

	m_sendingBindBatches.m_sendPostSpawnSnapshot.clear();
	return CigOptionalErrorResult<SDisconnectionInfo>::MakeSuccess();
}

bool CReplicationViewAsyncSpawns::ShouldBlockBindBatch(const CReplicatedEntityView& repEntView)
{
	if ((repEntView.m_modifiers & 1) != 0)
	{
		return false;
	}

	CigPODWeakPtr<const CReplicatedEntity> pRepEnt = repEntView.m_pReplicatedEntity;
	if (pRepEnt->IsUnstreamable() && !CNetwork::Get()->AllowAuthoritativeUnstreamables())
	{
		return false;
	}

	return !pRepEnt->HasAuthoritativeHost();
}
