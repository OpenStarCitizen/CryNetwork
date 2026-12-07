#include "StdAfx.h"
#include "ReplicationViewEntityGraph.h"

#include <algorithm>
#include <numeric>
#include <utility>

#include "NetCVars.h"
#include "Network.h"
#include "Replication/CET_EntityGraph.h"
#include "Replication/CET_ReplicationView.h"
#include "Gateway/ConnectionIdManager.h"
#include "Replication/ContextEstablisher.h"
#include "Replication/IReplicationModel.h"
#include "Replication/ReplicatedEntity.h"
#include "Replication/ReplicatedEntityView.h"
#include "Replication/Services/EntityGraphService.h"

namespace
{
	struct SPriorityBucketInfo
	{
		unsigned int m_filterFlags;
		int m_registeredCVar;
		int m_share;
	};

	SPriorityBucketInfo g_priorityBucketInfos[3] =
	{
		{ 1, 10, 10 },
		{ 2, 5, 5 },
		{ 4, 1, 1 }
	};

	const unsigned int g_entityGraphReplicatedViewEvents[eCVS_NUM_STATES] =
	{
		0,
		0,
		0,
		0,
		eRVE_UnstreamableBinds,
		eRVE_UnstreamableBinds,
		eRVE_UnstreamableBinds | eRVE_StreamableBinds,
		eRVE_UnstreamableBinds | eRVE_StreamableBinds,
		eRVE_UnstreamableBinds | eRVE_StreamableBinds | eRVE_ViewSync | eRVE_IndependentlyStreamables | eRVE_NoBindCulling,
		eRVE_UnstreamableBinds | eRVE_StreamableBinds | eRVE_ViewSync | eRVE_IndependentlyStreamables | eRVE_NoBindCulling,
		eRVE_UnstreamableBinds | eRVE_StreamableBinds | eRVE_ViewSync | eRVE_IndependentlyStreamables | eRVE_NoBindCulling,
		eRVE_UnstreamableBinds | eRVE_StreamableBinds | eRVE_ViewSync | eRVE_IndependentlyStreamables | eRVE_NoBindCulling,
		eRVE_UnstreamableBinds | eRVE_StreamableBinds | eRVE_ViewSync | eRVE_IndependentlyStreamables | eRVE_NoBindCulling,
		eRVE_UnstreamableBinds | eRVE_StreamableBinds | eRVE_ViewSync | eRVE_IndependentlyStreamables | eRVE_NoBindCulling,
		eRVE_UnstreamableBinds | eRVE_StreamableBinds | eRVE_ViewSync | eRVE_IndependentlyStreamables | eRVE_NoBindCulling,
		eRVE_UnstreamableBinds | eRVE_StreamableBinds | eRVE_ViewSync | eRVE_IndependentlyStreamables | eRVE_NoBindCulling,
		eRVE_UnstreamableBinds | eRVE_StreamableBinds | eRVE_ViewSync | eRVE_IndependentlyStreamables | eRVE_NoBindCulling,
		0
	};

	void OnPriorityShareChanged(ICVar* pCVar)
	{
		int commonGcd = g_priorityBucketInfos[2].m_share;
		for (int i = 0; i < 2; ++i)
		{
			const int val = std::max(1, g_priorityBucketInfos[i].m_registeredCVar);
			commonGcd = std::gcd(val, commonGcd);
		}

		CRY_ASSERT(commonGcd > 0);
		for (int bucketIndex = 0; bucketIndex < 3; ++bucketIndex)
		{
			CRY_ASSERT(g_priorityBucketInfos[bucketIndex].m_registeredCVar >= commonGcd);
			g_priorityBucketInfos[bucketIndex].m_share = g_priorityBucketInfos[bucketIndex].m_registeredCVar / commonGcd;
		}
	}
}

void CReplicationViewEntityGraph::CEntityIdRingBuffer::Resize(size_t newSize)
{
	if (newSize == m_buffer.size())
	{
		return;
	}

	std::vector<EntityId> newBuffer(newSize, INVALID_ENTITYID);
	const size_t oldSize = m_buffer.size();
	const size_t copyCount = std::min(oldSize, newSize);
	for (size_t i = 0; i < copyCount; ++i)
	{
		const size_t srcIndex = (m_index + oldSize - 1 - i) % oldSize;
		newBuffer[copyCount - 1 - i] = m_buffer[srcIndex];
	}

	m_buffer = std::move(newBuffer);
	m_index = (newSize > 0) ? (copyCount % newSize) : 0;
}

CReplicationViewEntityGraph::CReplicationViewEntityGraph(IReplicationModel* pReplicationModel)
	: CReplicationView(CryStringT<char>("EntityGraph"), pReplicationModel, CConnectionIdManager::Get().Allocate())
	, m_pCompletionQueue(std::make_shared<SCompletionQueueProvider>("CReplicationViewEntityGraph", 1))
	, m_pEntityGraphClient(nullptr)
	, m_nextBatchId(0)
	, m_pEntityGraphService(nullptr)
	, m_bWrite(false)
	, m_priorityBuckets()
	, m_priorityBucketIndex(0)
	, m_priorityBucketSharesRemaining(0)
	, m_recentlyRemovedEntities()
{
	m_recentlyRemovedEntities.m_buffer.resize(CNetCVars::Get().net_entity_graph_recently_removed_size, INVALID_ENTITYID);

	m_pEntityGraphClient = std::make_unique<CAsyncClient<sc::internal::services::entitygraph::v1::EntityGraphService>>(
		m_pCompletionQueue,
		CNetCVars::Get().net_entity_graph_endpoint);

	m_pEntityGraphService = std::make_unique<CEntityGraphService>(*this, *m_pEntityGraphClient);

	m_pEntityGraphService->ListenForCrossShardStows([this](EntityId entityId)
	{
		ProcessStowCrossShard(entityId);
	});

	m_pEntityGraphService->ListenForEntityOwnershipChanges([this](EntityId entityId, const SReplicatedOwnership& ownership)
	{
		if (m_pReplicationModel != nullptr)
		{
			m_pReplicationModel->RecvEntityOwnershipChange(entityId, ownership);
		}
	});

	m_pEntityGraphService->ListenForForeignStows([this](const eastl::span<EntityId>& entities)
	{
		if (m_pReplicationModel != nullptr)
		{
			m_pReplicationModel->RecvForeignStows(entities);
		}
	});

	if (gEnv->pConsole != nullptr)
	{
		ICVar* pShare0 = gEnv->pConsole->GetCVar("net_entity_graph_priority_share_0");
		if (pShare0 != nullptr)
		{
			g_priorityBucketInfos[0].m_registeredCVar = pShare0->GetIVal();
			pShare0->SetOnChangeCallback(&OnPriorityShareChanged);
		}
		ICVar* pShare1 = gEnv->pConsole->GetCVar("net_entity_graph_priority_share_1");
		if (pShare1 != nullptr)
		{
			g_priorityBucketInfos[1].m_registeredCVar = pShare1->GetIVal();
			pShare1->SetOnChangeCallback(&OnPriorityShareChanged);
		}
		ICVar* pShare2 = gEnv->pConsole->GetCVar("net_entity_graph_priority_share_2");
		if (pShare2 != nullptr)
		{
			g_priorityBucketInfos[2].m_registeredCVar = pShare2->GetIVal();
			pShare2->SetOnChangeCallback(&OnPriorityShareChanged);
		}
		OnPriorityShareChanged(nullptr);
	}

	m_pEstablisher = std::make_unique<CContextEstablisher>(CryStringT<char>("EntityGraph"), "");
	AddFetchDatabaseVersion(m_pEstablisher.get(), eCVS_WaitForUniverse);
	m_pEstablisher->AddTaskAtStartWithoutTimeOut(eCVS_ReadyToReplicate, new CCET_SeedShardAndWaitForActivation(this));
	m_pEstablisher->AddTask(eCVS_ReadyToReplicate, new CCET_QueryEntityClassRegistry());
	m_pEstablisher->AddTask(eCVS_ReplicateUnstreamables, new CCET_PullRootUnstreamables(this));
	m_pEstablisher->AddTask(eCVS_Populate, new CCET_CreateActivationListener(this));
	m_pEstablisher->AddTask(eCVS_Populate, new CCET_PullStreamableEntities(this));
	AddViewChangeStates(m_pEstablisher.get(), this);
}

unsigned int CReplicationViewEntityGraph::GetReplicationViewEvents(EContextViewState state) const
{
	CRY_ASSERT(state < eCVS_NUM_STATES);
	return g_entityGraphReplicatedViewEvents[state];
}

unsigned int CReplicationViewEntityGraph::GetReplicationViewEvents() const
{
	CRY_ASSERT(m_localState < eCVS_NUM_STATES);
	return g_entityGraphReplicatedViewEvents[m_localState];
}

void CReplicationViewEntityGraph::ScheduleWriteMessages()
{
	if (!m_bWrite && !IsDying())
	{
		m_bWrite = true;
		std::weak_ptr<CReplicationViewEntityGraph> pWeakSelf = std::static_pointer_cast<CReplicationViewEntityGraph>(shared_from_this());
		CNetwork::Get()->GetScheduler().QueueJob(ENetSchedulerPhase::WriteMessages, [pWeakSelf]()
		{
			std::shared_ptr<CReplicationViewEntityGraph> pSelf = pWeakSelf.lock();
			if (pSelf != nullptr)
			{
				pSelf->WriteMessages();
			}
		});
	}
}

void CReplicationViewEntityGraph::ProcessAcks()
{
	m_pEntityGraphService->ProcessMutationAcknowledgments([this](const CEntityGraphService::SQueuedMutationAcknowledgment& acknowledgment)
	{
		bool pushedTrace = false;
		for (size_t i = 0; i < sizeof(acknowledgment.m_requestId.m_traceId.uTraceId); ++i)
		{
			if (acknowledgment.m_requestId.m_traceId.uTraceId[i] != 0)
			{
				STraceScope::Push(acknowledgment.m_requestId.m_traceId);
				pushedTrace = true;
				break;
			}
		}

		CigPODWeakPtr<CReplicatedEntityView> pRepEntView = GetReplicatedEntityView(acknowledgment.m_requestId.m_entityId);
		if (pRepEntView.IsValid())
		{
			uint8_t ackStatusOut = 0;
			if (!pRepEntView->Ack(acknowledgment.m_requestId.m_entitySequenceNumber, acknowledgment.m_acknowledgeSuccess, ackStatusOut))
			{
				MarkEntityDirty(pRepEntView);
			}
		}
		else if (!acknowledgment.m_acknowledgeSuccess)
		{
			cigTrace(
				static_cast<ESeverity>(3),
				{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(50), static_cast<ETraceTag>(113) },
				"EntityRemovedBeforeHierarchyUpdate",
				"An entity was removed before its hierarchy update was processed. EntityId=$$, entitySequenceNumber=$$, acknowledged=$$",
				STraceScope::GetTraceId(),
				acknowledgment.m_requestId.m_entityId,
				acknowledgment.m_requestId.m_entitySequenceNumber.GetValue(),
				acknowledgment.m_acknowledgeSuccess);
		}

		if (pushedTrace)
		{
			STraceScope::Pop();
		}
	});
}

void CReplicationViewEntityGraph::WriteMessages()
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

	m_bWrite = false;
	if (IsDying())
	{
		return;
	}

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

	m_recentlyRemovedEntities.Resize(CNetCVars::Get().net_entity_graph_recently_removed_size);

	ProcessAcks();
	m_pEntityGraphService->ProcessPendingStowsAndBuries();

	unsigned int maxMutations = CNetCVars::Get().net_entity_graph_max_mutations_per_frame;
	for (unsigned int emptyBuckets = 0; emptyBuckets < 3 && maxMutations > 0;)
	{
		CThreadSafeCircularBuffer<CigPODWeakPtr<CReplicatedEntityView>>& bucket = m_priorityBuckets[m_priorityBucketIndex];
		if (m_priorityBucketSharesRemaining == 0)
		{
			m_priorityBucketSharesRemaining = g_priorityBucketInfos[m_priorityBucketIndex].m_share;
		}

		CigPODWeakPtr<CReplicatedEntityView> pRepEntView;
		if (!bucket.Pop(pRepEntView))
		{
			++emptyBuckets;
			m_priorityBucketIndex = static_cast<uint8_t>((m_priorityBucketIndex + 1) % 3);
			m_priorityBucketSharesRemaining = g_priorityBucketInfos[m_priorityBucketIndex].m_share;
			continue;
		}

		emptyBuckets = 0;
		if (pRepEntView.IsValid())
		{
			const uint16_t priorityMask = g_priorityBucketInfos[m_priorityBucketIndex].m_filterFlags;
			if (m_pEntityGraphService->MutateEntity(pRepEntView, priorityMask, false))
			{
				--maxMutations;
				if (m_priorityBucketSharesRemaining > 0)
				{
					--m_priorityBucketSharesRemaining;
				}
			}
		}

		if (m_priorityBucketSharesRemaining == 0)
		{
			m_priorityBucketIndex = static_cast<uint8_t>((m_priorityBucketIndex + 1) % 3);
			m_priorityBucketSharesRemaining = g_priorityBucketInfos[m_priorityBucketIndex].m_share;
		}
	}

	m_pEntityGraphService->UpdateWrite(maxMutations);

	for (const CThreadSafeCircularBuffer<CigPODWeakPtr<CReplicatedEntityView>>& bucket : m_priorityBuckets)
	{
		if (!bucket.IsEmpty())
		{
			ScheduleWriteMessages();
			break;
		}
	}

	if (pushedTrace)
	{
		STraceScope::Pop();
	}
}

bool CReplicationViewEntityGraph::Bind(const std::vector<eastl::span<CigPODWeakPtr<const CReplicatedEntity>>, TempAllocator<eastl::span<CigPODWeakPtr<const CReplicatedEntity>>>>& batches)
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

	if (IsDying() || batches.empty())
	{
		return false;
	}

	bool bAnyBound = false;
	for (const eastl::span<CigPODWeakPtr<const CReplicatedEntity>>& span : batches)
	{
		for (const CigPODWeakPtr<const CReplicatedEntity>& pRepEnt : span)
		{
			if (!pRepEnt.IsValid())
			{
				continue;
			}

			CigPODWeakPtr<CReplicatedEntityView> pRepEntView = CreateEntityView(pRepEnt);
			if (pRepEntView.IsValid())
			{
				pRepEntView->SetBindState(CReplicatedEntityView::EBindState::Bound);
				if (pRepEnt->HasLocalAuthority())
				{
					MarkEntityDirty(pRepEntView);
				}
				bAnyBound = true;
			}
		}
	}

	return bAnyBound;
}

bool CReplicationViewEntityGraph::BindBatchAsyncSpawnsCompleted(unsigned int batchId)
{
	return true;
}

bool CReplicationViewEntityGraph::Unbind(const std::vector<eastl::span<CigPODWeakPtr<const CReplicatedEntity>>, TempAllocator<eastl::span<CigPODWeakPtr<const CReplicatedEntity>>>>& batches)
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
			if (!pRepEnt.IsValid())
			{
				continue;
			}

			CigPODWeakPtr<CReplicatedEntityView> pRepEntView = GetReplicatedEntityView(pRepEnt);
			if (pRepEntView.IsValid())
			{
				const EntityId entityId = pRepEnt->GetEntityId();
				if (!m_recentlyRemovedEntities.m_buffer.empty())
				{
					m_recentlyRemovedEntities.m_buffer[m_recentlyRemovedEntities.m_index] = entityId;
					m_recentlyRemovedEntities.m_index = (m_recentlyRemovedEntities.m_index + 1) % m_recentlyRemovedEntities.m_buffer.size();
				}
				DestroyEntityView(pRepEntView);
			}
		}
	}

	return true;
}

void CReplicationViewEntityGraph::ProcessStowCrossShard(EntityId entityId)
{
	if (m_pReplicationModel != nullptr)
	{
		m_pReplicationModel->RecvCrossShardStow(entityId);
	}
}

void CReplicationViewEntityGraph::Stow(CigPODWeakPtr<const CReplicatedEntity> pRootRepEnt, const eastl::span<CigPODWeakPtr<const CReplicatedEntity>>& destroyEntities, const SStowRequest& stowRequest)
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

	if (pRootRepEnt.IsValid() && !destroyEntities.empty())
	{
		Stow(pRootRepEnt->GetEntityId(), destroyEntities, stowRequest);
	}
}

void CReplicationViewEntityGraph::Stow(EntityId rootEntityId, const eastl::span<CigPODWeakPtr<const CReplicatedEntity>>& destroyEntities, const SStowRequest& stowRequest)
{
	if (rootEntityId == INVALID_ENTITYID)
	{
		return;
	}

	const unsigned int batchId = m_nextBatchId++;
	m_pEntityGraphService->StowBatchBegin(batchId);
	m_pEntityGraphService->StowBatchBeginStow(batchId);

	for (const CigPODWeakPtr<const CReplicatedEntity>& pRepEnt : destroyEntities)
	{
		if (!pRepEnt.IsValid())
		{
			continue;
		}

		const EntityId entityId = pRepEnt->GetEntityId();
		CigPODWeakPtr<CReplicatedEntityView> pRepEntView = GetReplicatedEntityView(entityId);
		if (pRepEntView.IsValid())
		{
			if (!m_recentlyRemovedEntities.m_buffer.empty())
			{
				m_recentlyRemovedEntities.m_buffer[m_recentlyRemovedEntities.m_index] = entityId;
				m_recentlyRemovedEntities.m_index = (m_recentlyRemovedEntities.m_index + 1) % m_recentlyRemovedEntities.m_buffer.size();
			}

			m_pEntityGraphService->StowBatchPrepare(batchId, entityId, pRepEntView);
			DestroyEntityView(pRepEntView);
		}
	}

	m_pEntityGraphService->StowBatchEndStow(batchId, rootEntityId, stowRequest);
	m_pEntityGraphService->StowBatchEnd(batchId);
}

void CReplicationViewEntityGraph::Bury(CigPODWeakPtr<const CReplicatedEntity> pRootRepEnt, const eastl::span<CigPODWeakPtr<const CReplicatedEntity>>& destroyEntities)
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

	if (!pRootRepEnt.IsValid() || destroyEntities.empty())
	{
		return;
	}

	m_pEntityGraphService->Bury(pRootRepEnt, destroyEntities);

	for (const CigPODWeakPtr<const CReplicatedEntity>& pRepEnt : destroyEntities)
	{
		if (!pRepEnt.IsValid())
		{
			continue;
		}

		const EntityId entityId = pRepEnt->GetEntityId();
		CigPODWeakPtr<CReplicatedEntityView> pRepEntView = GetReplicatedEntityView(entityId);
		if (pRepEntView.IsValid())
		{
			if (!m_recentlyRemovedEntities.m_buffer.empty())
			{
				m_recentlyRemovedEntities.m_buffer[m_recentlyRemovedEntities.m_index] = entityId;
				m_recentlyRemovedEntities.m_index = (m_recentlyRemovedEntities.m_index + 1) % m_recentlyRemovedEntities.m_buffer.size();
			}

			DestroyEntityView(pRepEntView);
		}
	}
}

void CReplicationViewEntityGraph::OnExternalEntityRemoval(const eastl::span<CigPODWeakPtr<const CReplicatedEntity>>& entities)
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

	for (const CigPODWeakPtr<const CReplicatedEntity>& pRepEnt : entities)
	{
		if (!pRepEnt.IsValid())
		{
			continue;
		}

		const EntityId entityId = pRepEnt->GetEntityId();
		CigPODWeakPtr<CReplicatedEntityView> pRepEntView = GetReplicatedEntityView(entityId);
		if (pRepEntView.IsValid())
		{
			if (!m_recentlyRemovedEntities.m_buffer.empty())
			{
				m_recentlyRemovedEntities.m_buffer[m_recentlyRemovedEntities.m_index] = entityId;
				m_recentlyRemovedEntities.m_index = (m_recentlyRemovedEntities.m_index + 1) % m_recentlyRemovedEntities.m_buffer.size();
			}
			DestroyEntityView(pRepEntView);
		}
	}
}

void CReplicationViewEntityGraph::StowFailed(EntityId entityId)
{
	if (m_pReplicationModel != nullptr)
	{
		m_pReplicationModel->RecvStowFailed(entityId);
	}
}

void CReplicationViewEntityGraph::MarkEntityDirty(CigPODWeakPtr<CReplicatedEntityView> pRepEntView)
{
	if (!pRepEntView.IsValid())
	{
		return;
	}

	const uint16_t dirtyFlags = pRepEntView->GetDirtyPriorityFlags();
	for (int bucketIndex = 0; bucketIndex < 3; ++bucketIndex)
	{
		if ((dirtyFlags & g_priorityBucketInfos[bucketIndex].m_filterFlags) != 0)
		{
			m_priorityBuckets[bucketIndex].Push(pRepEntView);
		}
	}

	ScheduleWriteMessages();
}

void CReplicationViewEntityGraph::SendEntityLayoutChange(CigPODWeakPtr<const CReplicatedEntity> pRepEnt)
{
}

void CReplicationViewEntityGraph::SendChangeAuthority(const eastl::span<CigPODWeakPtr<const CReplicatedEntity>>& entities, bool bAuthority)
{
}

void CReplicationViewEntityGraph::RequestViewSyncForEntity(CigPODWeakPtr<const CReplicatedEntity> pRepEnt, uint16_t flags)
{
	CigPODWeakPtr<CReplicatedEntityView> pRepEntView = GetReplicatedEntityView(pRepEnt);
	if (pRepEntView.IsValid())
	{
		pRepEntView->SetDirtyPriorityFlags(flags);
		MarkEntityDirty(pRepEntView);
	}
}

void CReplicationViewEntityGraph::ClearAllState()
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

	if (m_pEntityGraphService != nullptr)
	{
		m_pEntityGraphService->Shutdown();
	}

	for (CThreadSafeCircularBuffer<CigPODWeakPtr<CReplicatedEntityView>>& bucket : m_priorityBuckets)
	{
		CigPODWeakPtr<CReplicatedEntityView> unused;
		while (bucket.Pop(unused))
		{
		}
	}

	CReplicationView::ClearAllState();
}

void CReplicationViewEntityGraph::ProcessEntityGraphResponse()
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

	if (m_pEntityGraphService == nullptr)
	{
		return;
	}

	eastl::vector<CigPODWeakPtr<CReplicatedEntity>> repEntities;
	m_pEntityGraphService->ProcessResponses([this, &repEntities](CigPODWeakPtr<CReplicatedEntity> pRepEnt, SQueryMetadata& metadata)
	{
		if (pRepEnt.IsValid())
		{
			repEntities.push_back(pRepEnt);
		}
	});

	if (!repEntities.empty() && m_pReplicationModel != nullptr)
	{
		m_pReplicationModel->OnEntityGraphEntitiesLoaded(eastl::span<CigPODWeakPtr<CReplicatedEntity>>(repEntities.data(), repEntities.size()));
	}
}

void CReplicationViewEntityGraph::PullRootUnstreamables(CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>& taskResult)
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

	CRY_ASSERT(gEnv->GetShardId()[0] != '\0');

	m_pEntityGraphService->RequestUniverseUnstreamables(
		[this](CigPODWeakPtr<CReplicatedEntity> pRepEnt, SQueryMetadata& metadata)
		{
			if (pRepEnt.IsValid() && m_pReplicationModel != nullptr)
			{
				m_pReplicationModel->OnEntityGraphEntityLoaded(pRepEnt);
			}
		},
		[&taskResult](EEntityGraphResponseCode responseCode) -> bool
		{
			if (responseCode == EEntityGraphResponseCode::Success)
			{
				taskResult = CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeSuccess(IContextEstablishTask::EResult::Finished);
				return true;
			}

			taskResult = CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeError(
				SDisconnectionInfo(41023, "Failed to pull universe unstreamables from EntityGraph (%d)", static_cast<int>(responseCode)));
			return false;
		});
}

void CReplicationViewEntityGraph::PullZoneHosts(const std::vector<EntityId>& zoneHosts, CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>& taskResult)
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

	m_pEntityGraphService->RequestZoneHosts(
		zoneHosts,
		[this](CigPODWeakPtr<CReplicatedEntity> pRepEnt, SQueryMetadata& metadata)
		{
			if (pRepEnt.IsValid() && m_pReplicationModel != nullptr)
			{
				m_pReplicationModel->OnEntityGraphEntityLoaded(pRepEnt);
			}
		},
		[&taskResult](EEntityGraphResponseCode responseCode) -> bool
		{
			if (responseCode == EEntityGraphResponseCode::Success)
			{
				taskResult = CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeSuccess(IContextEstablishTask::EResult::Finished);
				return true;
			}

			taskResult = CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeError(
				SDisconnectionInfo(41023, "Failed to pull zone hosts from EntityGraph (%d)", static_cast<int>(responseCode)));
			return false;
		});
}

void CReplicationViewEntityGraph::PullActivatedSubTree(EntityId entityId, const SInventoryId& inventoryId)
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

	m_pEntityGraphService->RequestSubTree(
		entityId,
		inventoryId,
		[this, inventoryId](CigPODWeakPtr<CReplicatedEntity> pRepEnt, SQueryMetadata& metadata)
		{
			if (pRepEnt.IsValid() && m_pReplicationModel != nullptr)
			{
				m_pReplicationModel->OnEntityGraphEntityLoaded(pRepEnt);
			}
		},
		[entityId](EEntityGraphResponseCode responseCode) -> bool
		{
			return responseCode == EEntityGraphResponseCode::Success;
		});
}

void CReplicationViewEntityGraph::CreateActivationListener()
{
	if (gEnv->bShardPersistence && !gEnv->bClient)
	{
		m_pEntityGraphService->ListenForActivation([this](EntityId entityId, const SInventoryId& inventoryId)
		{
			PullActivatedSubTree(entityId, inventoryId);
		});
	}
}

CigResult<EContextEstablisherTickResult, SDisconnectionInfo> CReplicationViewEntityGraph::TickEstablisher()
{
	if (m_pEntityGraphClient != nullptr)
	{
		m_pEntityGraphClient->Update();
	}

	ProcessEntityGraphResponse();
	return CReplicationView::TickEstablisher();
}
