#include "StdAfx.h"
#include "Replication/ReplicationLayer.h"

#include <atomic>
#include <cstring>
#include <utility>

#include <CryCore/Assert/CryAssert.h>
#include <CryCore/Memory/CigMemory.h>
#include <CryEntitySystem/IEntity.h>
#include <CryEntitySystem/IEntitySystem.h>
#include <CrySystem/ISystem.h>
#include <CrySystem/Profiling/CigProfile.h>
#include <CrySystem/Trace/CigTrace.h>
#include <CrySystem/Trace/STraceScope.h>

#include "NetCVars.h"
#include "Network.h"
#include "Replication/HostType.h"
#include "Replication/ReplicatedEntity.h"
#include "Replication/ReplicationModel.h"

namespace
{
	std::atomic<uint32_t> g_debugTotalQueuedFunctors[6] = {};

	bool IsValidStowBuryRequest(EntityId entityId, bool isStow, const SInventoryId& inventoryId)
	{
		if (gEnv->pEntitySystem == nullptr)
		{
			return true;
		}

		const ETraceTag actionTag = isStow ? static_cast<ETraceTag>(166) : static_cast<ETraceTag>(34);
		IEntity* pEntity = gEnv->pEntitySystem->GetEntity(entityId);
		if (pEntity == nullptr)
		{
			const CryStackStringT<char, 512> invIdStr = isStow ? inventoryId.ToString() : CryStackStringT<char, 512>("INVALID");
			CIG_TRACE_LOG(
				static_cast<ESeverity>(5),
				{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(50), actionTag },
				"Stow/Bury Streamed Out Entity",
				"Requested [$$] for Aggregate Entity: [$$]. Inventory id if Stow [$$]",
				isStow ? "Stow" : "Bury",
				entityId,
				invIdStr.c_str());
			return true;
		}

		const bool isUnstreamable = pEntity->CheckFlags(ENTITY_FLAG_NOT_STREAMABLE);
		const bool isOcSpawned = pEntity->CheckFlags(ENTITY_FLAG_OBJECT_CONTAINER_SPAWNED);
		const bool isReplicationRoot = pEntity->CheckFlags(ENTITY_FLAG_REPLICATION_ROOT);
		if (gEnv->bEditor || (!isUnstreamable && !isOcSpawned && isReplicationRoot))
		{
			const CryStackStringT<char, 512> invIdStr = isStow ? inventoryId.ToString() : CryStackStringT<char, 512>("INVALID");
			CIG_TRACE_LOG(
				static_cast<ESeverity>(5),
				{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(50), actionTag },
				isStow ? "Entity Stow Request (ReplicationLayer)" : "Entity Bury Request (ReplicationLayer)",
				"Requested [$$] for Aggregate Entity: [$$] Name: [$$] with Flags: [$$]. Inventory id if Stow [$$]",
				isStow ? "Stow" : "Bury",
				entityId,
				pEntity->GetName(),
				static_cast<uint32_t>(pEntity->GetFlags()),
				invIdStr.c_str());
			return true;
		}

		const IEntityPtr pParentEntity = pEntity->GetParent();
		const ETraceTag teamTag = static_cast<ETraceTag>(static_cast<uint8_t>(gEnv->pSystem->GetDevTeamForCurrentProfiler()) + 205);
		CIG_TRACE_LOG(
			static_cast<ESeverity>(2),
			{ teamTag, static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), actionTag },
			isStow ? "Invalid Entity Stow Request (ReplicationLayer)" : "Invalid Entity Bury Request (ReplicationLayer)",
			"The entity is either an unstreamable, object-container-spawned or not a replication-root. entityId:[$$] name:[$$] className:[$$] flags:[$$] unstreamable:[$$] object-container-spawned:[$$] replication-root:[$$] parentId:[$$] parentName:[$$]",
			pEntity->GetId(),
			pEntity->GetName(),
			pEntity->GetClass()->GetName(),
			static_cast<uint32_t>(pEntity->GetFlags()),
			isUnstreamable,
			isOcSpawned,
			isReplicationRoot,
			pParentEntity ? pParentEntity->GetId() : INVALID_ENTITYID,
			pParentEntity ? pParentEntity->GetName() : "UNKNOWN");
		return false;
	}
}

CReplicationLayer::CReplicationLayer(IGameContext* pGameContext, unsigned int flags)
{
	void* pStorage = _aligned_malloc(sizeof(CReplicationModel), 64);
	m_pReplicationModel.reset(new (pStorage) CReplicationModel(pGameContext, flags));
}

CReplicationLayer::~CReplicationLayer()
{
	CIG_PROFILE_SECTION(PROFILE_NETWORK, "Destroy CReplicationModel");
	if (m_pReplicationModel != nullptr)
	{
		CReplicationModel* pModel = m_pReplicationModel.release();
		pModel->~CReplicationModel();
		_aligned_free(pModel);
	}
}

IReplicationModel* CReplicationLayer::GetIReplicationModel()
{
	return m_pReplicationModel.get();
}

CReplicationModel* CReplicationLayer::GetReplicationModel()
{
	return m_pReplicationModel.get();
}

bool CReplicationLayer::IsLoadingOrStartingUp() const
{
	return m_pReplicationModel->m_currentState < EContextViewState::eCVS_InGame;
}

void CReplicationLayer::OnStartNetworkFrame_Sync()
{
	m_pReplicationModel->OnStartNetworkFrame_Sync();
}

void CReplicationLayer::OnStartNetworkFrame_Async()
{
	m_pReplicationModel->OnStartNetworkFrame_Async();
}

void CReplicationLayer::OnEndNetworkFrame(
	std::vector<JobManager::EBatchID, TempAllocator<JobManager::EBatchID>>& batchJobsBlockingMainThreadOut,
	std::vector<JobManager::EBatchID, TempAllocator<JobManager::EBatchID>>& batchJobsBlockingNetworkThreadOut)
{
	m_pReplicationModel->OnEndNetworkFrame(batchJobsBlockingMainThreadOut, batchJobsBlockingNetworkThreadOut);
}

void CReplicationLayer::DebugForceRebindEntity(EntityId entityId)
{
	CReplicationModel* pModel = m_pReplicationModel.get();
	pModel->m_functorQueue.Enqueue([pModel, entityId]()
	{
		pModel->RecvDebugForceRebindEntity(entityId, std::weak_ptr<IReplicationView>());
	});
}

void CReplicationLayer::GetProfilingStatistics(SNetworkProfilingStats& stats)
{
	CNetwork* pNetwork = CNetwork::Get();
	static const cig::static_function_name fn(__FUNCSIG__);
	pNetwork->GetGlobalLock().RLock(fn, "", true);

	stats.m_remoteHostTypeCounters.reserve(4);
	for (uint32_t i = 0; i < 4; ++i)
	{
		const char* szHostName = i != 0 ? GetHostTypeAsString(static_cast<EHostType>(i)) : "None";
		stats.m_remoteHostTypeCounters.emplace_back(szHostName, m_pReplicationModel->m_remoteHostTypeCounter[i]);
	}

	pNetwork->GetGlobalLock().RUnlock();
}

void CReplicationLayer::NetworkTickPreUpdate()
{
	m_pReplicationModel->NetworkTickPreUpdate();
}

void CReplicationLayer::NetworkTickPostUpdate()
{
	m_pReplicationModel->NetworkTickPostUpdate();
}

void CReplicationLayer::Editor_CloneAllBinds(std::vector<SNetworkBindParams>& outParams) const
{
	m_pReplicationModel->Editor_CloneAllBinds(outParams);
}

void CReplicationLayer::AsyncDisconnectPlayer(EntityId playerId, SDisconnectionInfo&& disconnection)
{
	if (m_pReplicationModel->GetLocalHostType() != EHostType::Replicant)
	{
		CRY_ASSERT_MESSAGE(false, "Only a Replicant can disconnect players from the shard - use ReleasePlayerFromShard()");
		return;
	}

	CReplicationModel* pModel = m_pReplicationModel.get();
	SDisconnectionInfo movedDisconnection(std::move(disconnection));
	pModel->m_functorQueue.Enqueue([pModel, playerId, disconnection = std::move(movedDisconnection)]() mutable
	{
		pModel->DoAsyncDisconnectPlayer(playerId, std::move(disconnection));
	});
}

void CReplicationLayer::ReleasePlayerFromShard(
	EntityId playerId,
	SDisconnectionInfo&& disconnection,
	std::vector<SStowRequest>&& stowRequests)
{
	if (m_pReplicationModel->GetLocalHostType() == EHostType::GameClient)
	{
		CRY_ASSERT_MESSAGE(false, "Clients cannot release players from the shard");
		return;
	}

	CReplicationModel* pModel = m_pReplicationModel.get();
	SDisconnectionInfo movedDisconnection(std::move(disconnection));
	std::vector<SStowRequest> movedStowRequests(std::move(stowRequests));
	pModel->m_functorQueue.Enqueue([pModel, playerId, disconnection = std::move(movedDisconnection), stowRequests = std::move(movedStowRequests)]() mutable
	{
		const eastl::span<SStowRequest> requestSpan(stowRequests.data(), stowRequests.size());
		pModel->RecvReleasePlayerFromShard(playerId, std::move(disconnection), requestSpan);
	});
}

void CReplicationLayer::BindChangeLayout(
	EReplicatedEntityHandle handle,
	CEntityComponentNetworkPtrWrapper pNetworkComponentWrapper,
	CSerializedEntityLayout&& layout)
{
	CReplicationModel* pModel = m_pReplicationModel.get();
	CSerializedEntityLayout movedLayout(std::move(layout));
	pModel->m_functorQueue.Enqueue([pModel, handle, pNetworkComponentWrapper, layout = std::move(movedLayout)]() mutable
	{
		CigPODWeakPtr<CReplicatedEntity> pRepEnt(handle);
		if (pRepEnt.IsValid())
		{
			pRepEnt->ChangeLayout(pNetworkComponentWrapper, std::move(layout));
		}
	});
}

void CReplicationLayer::TokenRequest(EReplicatedEntityHandle handle, const STokenRequestParams& requestParams)
{
	CReplicationModel* pModel = m_pReplicationModel.get();
	pModel->m_functorQueue.Enqueue([pModel, handle, requestParams]()
	{
		CigPODWeakPtr<CReplicatedEntity> pRepEnt(handle);
		if (pRepEnt.IsValid())
		{
			pModel->ProcessTokenRequest(nullptr, pRepEnt, requestParams);
		}
	});
}

void CReplicationLayer::TokenRelease(EReplicatedEntityHandle handle, uint16_t tokenId)
{
	CReplicationModel* pModel = m_pReplicationModel.get();
	pModel->m_functorQueue.Enqueue([pModel, handle, tokenId]()
	{
		CigPODWeakPtr<CReplicatedEntity> pRepEnt(handle);
		if (pRepEnt.IsValid())
		{
			pModel->ProcessTokenRelease(CNetwork::Get()->GetLocalNetworkNodeId(), pRepEnt, tokenId);
		}
	});
}

void CReplicationLayer::SendRemoteMethodCall(EReplicatedEntityHandle handle, SRemoteMethodCall&& remoteCall)
{
	if (handle == EReplicatedEntityHandle::Invalid)
	{
		CIG_TRACE_LOG(
			eSeverity_Warning,
			{ ETraceTag::Team_Network, ETraceTag::Network, ETraceTag::Replication },
			"Invalid Remote Method",
			"Rejected invalid remote method send");
		return;
	}
	CReplicationModel* pModel = m_pReplicationModel.get();
	SRemoteMethodCall movedRemoteCall(std::move(remoteCall));
	pModel->m_functorQueue.Enqueue([pModel, handle, remoteCall = std::move(movedRemoteCall)]() mutable
	{
		CigPODWeakPtr<const CReplicatedEntity> pRepEnt(handle);
		if (pRepEnt.IsValid())
		{
			const SNetworkNodeId localNodeId = CNetwork::Get()->GetLocalNetworkNodeId();
			pModel->RouteRemoteMethodCall(nullptr, localNodeId, SNetworkNodeId(), pRepEnt, std::move(remoteCall));
		}
	});
}

void CReplicationLayer::SendRemoteMethodCallResponse(
	EReplicatedEntityHandle handle,
	SNetworkNodeId toNodeId,
	SRemoteMethodCall&& remoteCall)
{
	if (handle == EReplicatedEntityHandle::Invalid)
	{
		CIG_TRACE_LOG(
			eSeverity_Warning,
			{ ETraceTag::Team_Network, ETraceTag::Network, ETraceTag::Replication },
			"Invalid Remote Method (Response)",
			"Rejected invalid remote method response send");
		return;
	}
	CReplicationModel* pModel = m_pReplicationModel.get();
	SRemoteMethodCall movedRemoteCall(std::move(remoteCall));
	pModel->m_functorQueue.Enqueue([pModel, handle, toNodeId, remoteCall = std::move(movedRemoteCall)]() mutable
	{
		CigPODWeakPtr<const CReplicatedEntity> pRepEnt(handle);
		if (pRepEnt.IsValid())
		{
			const SNetworkNodeId localNodeId = CNetwork::Get()->GetLocalNetworkNodeId();
			pModel->RouteRemoteMethodCall(nullptr, localNodeId, toNodeId, pRepEnt, std::move(remoteCall));
		}
	});
}

void CReplicationLayer::SendGameNetMsg(
	CSerializedBuffer&& buffer,
	const SNetworkNodeId& toNodeId,
	EGameNetMsgSendMode sendMode)
{
	CReplicationModel* pModel = m_pReplicationModel.get();
	CSerializedBuffer movedBuffer(std::move(buffer));
	pModel->m_functorQueue.Enqueue([pModel, buffer = std::move(movedBuffer), toNodeId, sendMode]() mutable
	{
		pModel->SendGameNetMsg(std::move(buffer), toNodeId, sendMode);
	});
}

void CReplicationLayer::AddEntityToDirtyList(EReplicatedEntityHandle handle)
{
	CigPODWeakPtr<CReplicatedEntity> pRepEnt(handle);
	if (pRepEnt.IsValid())
	{
		static const cig::static_function_name fn(__FUNCSIG__);
		m_pReplicationModel->m_fromGameDirtyEntitiesRWLock.RLock(fn, "", true);
		m_pReplicationModel->m_fromGameDirtyEntities.PushBack(pRepEnt);
		m_pReplicationModel->m_fromGameDirtyEntitiesRWLock.RUnlock();
	}
}

void CReplicationLayer::BindIndependentlyStreamableEntityToPlayer(EReplicatedEntityHandle handle, EntityId playerId)
{
	CRY_ASSERT_MESSAGE(handle != EReplicatedEntityHandle::INVALID, "Invalid handle argument");
	CRY_ASSERT_MESSAGE(playerId, "Invalid playerId argument");

	if (gEnv->bServer)
	{
		g_debugTotalQueuedFunctors[2].fetch_add(1, std::memory_order_relaxed);
		CReplicationModel* pModel = m_pReplicationModel.get();
		pModel->m_functorQueue.Enqueue([pModel, handle, playerId]()
		{
			CigPODWeakPtr<CReplicatedEntity> pRepEnt(handle);
			if (pRepEnt.IsValid())
			{
				pModel->DoBindIndependentlyStreamableEntityToPlayer(pRepEnt, playerId);
			}
		});
	}
}

void CReplicationLayer::UnbindIndependentlyStreamableEntityFromPlayer(EReplicatedEntityHandle handle, EntityId playerId)
{
	CRY_ASSERT_MESSAGE(handle != EReplicatedEntityHandle::INVALID, "Invalid handle argument");
	CRY_ASSERT_MESSAGE(playerId, "Invalid playerId argument");

	if (gEnv->bServer)
	{
		g_debugTotalQueuedFunctors[3].fetch_add(1, std::memory_order_relaxed);
		CReplicationModel* pModel = m_pReplicationModel.get();
		pModel->m_functorQueue.Enqueue([pModel, handle, playerId]()
		{
			CigPODWeakPtr<CReplicatedEntity> pRepEnt(handle);
			if (pRepEnt.IsValid())
			{
				pModel->DoUnbindIndependentlyStreamableEntityFromPlayer(pRepEnt, playerId);
			}
		});
	}
}

void CReplicationLayer::Create(const eastl::span<SNetworkBindParams>& bindParams)
{
	if (!gEnv->bServer)
	{
		CryFatalError("Creating replicated entities from pure clients is not allowed. Wherever this call originated from should not call this function");
	}

	eastl::vector<CigPODWeakPtr<CReplicatedEntity>, eastl::allocator> replicatedEntities;
	replicatedEntities.reserve(bindParams.size());

	eastl::vector<void*, eastl::allocator> allocatedMemory(bindParams.size(), nullptr);
	g_replicatedEntityAllocator.AllocateBatch(allocatedMemory);

	std::atomic<uint32_t> nextAllocatedIndex(0);
	for (SNetworkBindParams& params : bindParams)
	{
		const uint32_t index = nextAllocatedIndex.fetch_add(1, std::memory_order_relaxed);
		void* pSlot = allocatedMemory[index];
		CReplicatedEntity* pRepEnt = new (pSlot) CReplicatedEntity(std::move(params), SConnectionId(), CSequenceNumber<unsigned int>(0));
		replicatedEntities.push_back(CigPODWeakPtr<CReplicatedEntity>(pRepEnt));
	}

	if (!replicatedEntities.empty())
	{
		CReplicationModel* pModel = m_pReplicationModel.get();
		pModel->m_createQueue.Enqueue([pModel, replicatedEntities = std::move(replicatedEntities)]() mutable
		{
			pModel->Create(replicatedEntities, SInventoryId::INVALID);
		});
	}

	uint32_t leftoverIndex = nextAllocatedIndex.load(std::memory_order_relaxed);
	while (leftoverIndex < allocatedMemory.size())
	{
		g_replicatedEntityAllocator.DeallocateRawMemory(allocatedMemory[leftoverIndex]);
		++leftoverIndex;
	}
}

void CReplicationLayer::Bury(EntityId entityId)
{
	if (!gEnv->bServer && !gEnv->bIsService)
	{
		CryFatalError("Burying entities from pure clients is not allowed. Wherever this call originated from should not call this function");
	}

	bool pushedTraceScope = false;
	const STraceId& traceId = STraceScope::GetTraceId();
	bool isTraceZero = true;
	for (size_t i = 0; i < sizeof(traceId.uTraceId); ++i)
	{
		if (traceId.uTraceId[i] != 0)
		{
			isTraceZero = false;
			break;
		}
	}
	if (isTraceZero)
	{
		STraceScope::Push();
		pushedTraceScope = true;
	}

	if (IsValidStowBuryRequest(entityId, false, SInventoryId::INVALID))
	{
		CReplicationModel* pModel = m_pReplicationModel.get();
		pModel->m_functorQueue.Enqueue([pModel, entityId]()
		{
			CigPODWeakPtr<const CReplicatedEntity> pConstRepEnt = pModel->ExternalGetReplicatedEntity(entityId);
			if (pConstRepEnt.IsValid())
			{
				pModel->DoBury(INVALID_ENTITYID, CigPODWeakPtr<CReplicatedEntity>(const_cast<CReplicatedEntity*>(pConstRepEnt.Get())));
			}
		});
	}

	if (pushedTraceScope)
	{
		STraceScope::Pop();
	}
}

void CReplicationLayer::Stow(EntityId entityId, SStowRequest&& stowRequest)
{
	if (!gEnv->bServer)
	{
		CryFatalError("Stowing entities from pure clients is not allowed. Wherever this call originated from should not call this function");
	}

	CRY_ASSERT(entityId != INVALID_ENTITYID);
	CRY_ASSERT(stowRequest.inventoryId.IsValid());

	bool pushedTraceScope = false;
	const STraceId& traceId = STraceScope::GetTraceId();
	bool isTraceZero = true;
	for (size_t i = 0; i < sizeof(traceId.uTraceId); ++i)
	{
		if (traceId.uTraceId[i] != 0)
		{
			isTraceZero = false;
			break;
		}
	}
	if (isTraceZero)
	{
		STraceScope::Push();
		pushedTraceScope = true;
	}

	IsValidStowBuryRequest(entityId, true, stowRequest.inventoryId);

	CReplicationModel* pModel = m_pReplicationModel.get();
	SStowRequest movedRequest(std::move(stowRequest));
	pModel->m_functorQueue.Enqueue([pModel, entityId, stowRequest = std::move(movedRequest)]() mutable
	{
		CigPODWeakPtr<const CReplicatedEntity> pConstRepEnt = pModel->ExternalGetReplicatedEntity(entityId);
		if (pConstRepEnt.IsValid())
		{
			pModel->DoStow(CigPODWeakPtr<CReplicatedEntity>(const_cast<CReplicatedEntity*>(pConstRepEnt.Get())), std::move(stowRequest), INVALID_ENTITYID);
		}
	});

	if (pushedTraceScope)
	{
		STraceScope::Pop();
	}
}

void CReplicationLayer::SetPlayerInstanceId(
	EReplicatedEntityHandle handle,
	EPlayerInstanceSlot slot,
	EntityId instanceId)
{
	if (gEnv->bServer)
	{
		CReplicationModel* pModel = m_pReplicationModel.get();
		pModel->m_functorQueue.Enqueue([pModel, handle, slot, instanceId]()
		{
			CigPODWeakPtr<CReplicatedEntity> pRepEnt(handle);
			if (pRepEnt.IsValid())
			{
				pModel->RecvPlayerInstanceId(pRepEnt->GetEntityId(), slot, instanceId);
			}
		});
	}
}

void CReplicationLayer::SetAutoStowPolicy(EntityId entityId, SAutoStowPolicy&& stowPolicy)
{
	if (gEnv->bServer)
	{
		CRY_ASSERT(entityId != INVALID_ENTITYID);
		g_debugTotalQueuedFunctors[4].fetch_add(1, std::memory_order_relaxed);
		CReplicationModel* pModel = m_pReplicationModel.get();
		pModel->m_functorQueue.Enqueue([pModel, entityId, stowPolicy]() mutable
		{
			CigPODWeakPtr<const CReplicatedEntity> pConstRepEnt = pModel->ExternalGetReplicatedEntity(entityId);
			if (pConstRepEnt.IsValid())
			{
				const_cast<CReplicatedEntity*>(pConstRepEnt.Get())->SetAutoStowPolicy(std::move(stowPolicy));
			}
		});
	}
}

void CReplicationLayer::SetAutoStowPolicy(EReplicatedEntityHandle handle, SAutoStowPolicy&& stowPolicy)
{
	if (gEnv->bServer)
	{
		CRY_ASSERT(handle != EReplicatedEntityHandle::INVALID);
		g_debugTotalQueuedFunctors[5].fetch_add(1, std::memory_order_relaxed);
		CReplicationModel* pModel = m_pReplicationModel.get();
		pModel->m_functorQueue.Enqueue([pModel, handle, stowPolicy]() mutable
		{
			CigPODWeakPtr<CReplicatedEntity> pRepEnt(handle);
			if (pRepEnt.IsValid())
			{
				pRepEnt->SetAutoStowPolicy(std::move(stowPolicy));
			}
		});
	}
}

ISelectiveOCStreamingManager* CReplicationLayer::GetISelectiveOCStreamingManager()
{
	return m_pReplicationModel->m_pSelectiveOCStreamingManager;
}

void CReplicationLayer::SaveReplicationModel(ISaveGameSerializerHelper& serializer) const
{
	CNetwork* pNetwork = CNetwork::Get();
	pNetwork->SetIsSavingReplicationLayer(true);
	static const cig::static_function_name fn(__FUNCSIG__);
	pNetwork->GetGlobalLock().RLock(fn, "", true);
	m_pReplicationModel->SaveSerialize(serializer);
	pNetwork->GetGlobalLock().RUnlock();
	pNetwork->SetIsSavingReplicationLayer(false);
}

void CReplicationLayer::LoadReplicationModel(ISaveGameSerializerHelper& serializer)
{
	CNetwork* pNetwork = CNetwork::Get();
	static const cig::static_function_name fn(__FUNCSIG__);
	pNetwork->GetGlobalLock().WLock(fn, "", true);
	m_pReplicationModel->LoadSerialize(serializer);
	pNetwork->GetGlobalLock().WUnlock();
}

void CReplicationLayer::TeleportEntity(SEntityTeleportParams&& params)
{
	CReplicationModel* pModel = m_pReplicationModel.get();
	SEntityTeleportParams movedParams(std::move(params));
	pModel->m_functorQueue.Enqueue([pModel, params = std::move(movedParams)]() mutable
	{
		pModel->DoTeleportEntity(std::shared_ptr<IReplicationView>(), std::move(params));
	});
}

void CReplicationLayer::CreateStreamingBubble(SActiveStreamingBubble&& bubble)
{
	CReplicationModel* pModel = m_pReplicationModel.get();
	SActiveStreamingBubble movedBubble(std::move(bubble));
	pModel->m_functorQueue.Enqueue([pModel, bubble = std::move(movedBubble)]() mutable
	{
		pModel->RecvBubbleCreate(std::move(bubble), std::weak_ptr<IReplicationView>());
	});
}

void CReplicationLayer::DestroyStreamingBubble(CryGUID&& uuid)
{
	CReplicationModel* pModel = m_pReplicationModel.get();
	pModel->m_functorQueue.Enqueue([pModel, uuid]() mutable
	{
		pModel->RecvBubbleRemove(std::move(uuid));
	});
}

unsigned int CReplicationLayer::WriteStreamingGroupRootSummary(char* pBuffer, unsigned int bufferSize)
{
	CNetwork* pNetwork = CNetwork::Get();
	static const cig::static_function_name fn(__FUNCSIG__);
	pNetwork->GetGlobalLock().RLock(fn, "", true);
	const unsigned int written = m_pReplicationModel->WriteStreamingGroupRootSummaryBuffer(pBuffer, bufferSize);
	pNetwork->GetGlobalLock().RUnlock();
	return written;
}
