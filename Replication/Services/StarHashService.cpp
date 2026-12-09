#include "StdAfx.h"
#include "StarHashService.h"

#include <algorithm>
#include <cstdio>
#include <cstring>
#include <memory>
#include <utility>
#include <vector>

#include <CryCore/Memory/TempAllocator.h>
#include <CryThreading/CigBackgroundWork.h>
#include "CryAssert.h"
#include "CrySystem/File/CigFileIO.h"
#include "CrySystem/ISystem.h"
#include "CryThreading/IJobManager.h"
#include "NetCVars.h"
#include "NetScheduler.h"
#include "Network.h"
#include "Profiling/CigProfile.h"
#include "Replication/ReplicatedEntity.h"
#include "Replication/ReplicationModel.h"

namespace
{
	const int32_t kMinStarHashContainerReserveMB = 16;
	const int32_t kMaxStarHashContainerReserveMB = 1024;
	const double kStarHashProjectionConstant = 256.0;
	const double kStarHashHysteresisFactor = 1.0201;
	const size_t kMaxBubblesPerJobBatch = 4;
}

SStreamingGroupHostData::SStreamingGroupHostData(SStreamingGroupHostData&& other) noexcept
	: pRadixTree(std::move(other.pRadixTree))
	, streamedInReplicatedEntitiesLock()
	, streamedInReplicatedEntities(std::move(other.streamedInReplicatedEntities))
	, nRefCount_ChildStreamingGroupHostData(other.nRefCount_ChildStreamingGroupHostData)
	, pHostReplicatedEntity_DebugOnly(other.pHostReplicatedEntity_DebugOnly)
{
	other.nRefCount_ChildStreamingGroupHostData = 0;
	other.pHostReplicatedEntity_DebugOnly = nullptr;
}

SStreamingGroupHostData::~SStreamingGroupHostData() = default;

CStarHashService* CStarHashService::Create(bool enabled, bool bTimeSlicingEnabled)
{
	if (!enabled)
	{
		return nullptr;
	}

	return new CStarHashService(bTimeSlicingEnabled);
}

CStarHashService::CStarHashService(bool bTimeSlicingEnabled)
	: m_bTimeSlicingEnabled(bTimeSlicingEnabled)
{
	CryInterlockedInitializeSListHead(&m_DynamicObjectAllocatorPool);
}

CStarHashService::~CStarHashService()
{
	while (SInterlockedLinkedListEntry* pEntry = CryInterlockedPopEntrySList(&m_DynamicObjectAllocatorPool))
	{
		SDynamicObjectAllocatorPoolEntry* pPoolEntry = reinterpret_cast<SDynamicObjectAllocatorPoolEntry*>(pEntry);
		delete pPoolEntry;
	}
}

void CStarHashService::OnStreamingGroupCreated(
	CigPODWeakPtr<CReplicatedEntity> pReplicatedEntity,
	EntityId nHostEntityId,
	const StarHash& rStarHash)
{
	static_cast<void>(rStarHash);

	CRY_ASSERT(pReplicatedEntity.IsValid());
	CRY_ASSERT_MESSAGE(pReplicatedEntity->IsStarHashable(), "pReplicatedEntity->IsStarHashable()");

	const bool bIsBoundToAnyView = pReplicatedEntity->IsBoundToAnyView();

	CryAutoLock<CIGCriticalSection> streamingLock(m_StreamingLock);

	const cig::phmap_adapter::node_hash_map<EntityId, SStreamingGroupHostData, cig::hash<EntityId>, cig::equal_to<EntityId>, eastl::allocator>::const_iterator it =
		m_StreamingGroupsPerHost.find(pReplicatedEntity->GetEntityId());
	if (it != m_StreamingGroupsPerHost.end())
	{
		const CigPODWeakPtr<const CReplicatedEntity> pParentHost = pReplicatedEntity->GetParent();
		const CigPODWeakPtr<CReplicatedEntity> pOldHost = it->second.pHostReplicatedEntity_DebugOnly;
		CRY_ASSERT_MESSAGE(
			it == m_StreamingGroupsPerHost.end(),
			"Streaming group already exists somehow even though it shouldn't? refCount=%u, entityId=%llu, entityName=%s, entityClass=%s, currentHostId=%llu, currentHostName=%s, currentHostClass=%s oldHostId=%llu, oldHostName=%s, oldHostClass=%s",
			it->second.nRefCount_ChildStreamingGroupHostData,
			static_cast<uint64_t>(pReplicatedEntity->GetEntityId()),
			pReplicatedEntity->GetName(),
			pReplicatedEntity->GetEntityClassName(),
			pParentHost.IsValid() ? static_cast<uint64_t>(pParentHost->GetEntityId()) : 0ull,
			pParentHost.IsValid() ? pParentHost->GetName() : "No Parent",
			pParentHost.IsValid() ? pParentHost->GetEntityClassName() : "No Parent",
			pOldHost.IsValid() ? static_cast<uint64_t>(pOldHost->GetEntityId()) : 0ull,
			pOldHost.IsValid() ? pOldHost->GetName() : "Unknown",
			pOldHost.IsValid() ? pOldHost->GetEntityClassName() : "Unknown");
	}

	InsertIntoStarHashTree(pReplicatedEntity, nHostEntityId, bIsBoundToAnyView);
}

void CStarHashService::OnStreamingGroupDestroyed(
	CigPODWeakPtr<CReplicatedEntity> pReplicatedEntity,
	EntityId nHostEntityId,
	const StarHash& rStarHash)
{
	CRY_ASSERT(pReplicatedEntity.IsValid());
	if (nHostEntityId == INVALID_ENTITYID)
	{
		return;
	}

	CryAutoLock<CIGCriticalSection> streamingLock(m_StreamingLock);
	RemoveFromStarHashTree(pReplicatedEntity, nHostEntityId, rStarHash);
}

void CStarHashService::OnStarHashChanged(
	CigPODWeakPtr<CReplicatedEntity> pReplicatedEntity,
	EntityId nHostEntityId,
	const StarHash& rOldStarHash,
	const StarHash& rNewStarHash)
{
	static_cast<void>(rNewStarHash);

	CRY_ASSERT(pReplicatedEntity.IsValid());
	CRY_ASSERT_MESSAGE(pReplicatedEntity->GetParentId() == nHostEntityId, "pReplicatedEntity->GetParentId() == nHostEntityId");
	CRY_ASSERT_MESSAGE(pReplicatedEntity->IsStarHashable(), "pReplicatedEntity->IsStarHashable()");

	if (nHostEntityId == INVALID_ENTITYID)
	{
		return;
	}

	CryAutoLock<CIGCriticalSection> streamingLock(m_StreamingLock);

	const cig::phmap_adapter::node_hash_map<EntityId, SStreamingGroupHostData, cig::hash<EntityId>, cig::equal_to<EntityId>, eastl::allocator>::const_iterator itStreamingGroupsTree =
		m_StreamingGroupsPerHost.find(nHostEntityId);
	CRY_ASSERT_MESSAGE(
		itStreamingGroupsTree != m_StreamingGroupsPerHost.end(),
		"itStreamingGroupsTree != m_StreamingGroupsPerHost.end()");

	const Vec3_tpl<double> vPosition = pReplicatedEntity->GetTransform().Get().t;
	const double fStreamingGroupRadius = pReplicatedEntity->GetStreamingGroupRadius().Get();

	itStreamingGroupsTree->second.pRadixTree->Update(
		m_StreamingGroupsPerHost,
		pReplicatedEntity,
		rOldStarHash,
		vPosition,
		fStreamingGroupRadius);
}

void CStarHashService::OnFlagsChanged(
	CigPODWeakPtr<CReplicatedEntity> pReplicatedEntity,
	EntityId nHostEntityId)
{
	CRY_ASSERT(pReplicatedEntity.IsValid());
	CRY_ASSERT_MESSAGE(pReplicatedEntity->IsStarHashable(), "pReplicatedEntity->IsStarHashable()");
	CRY_ASSERT_MESSAGE(pReplicatedEntity->GetParentId() == nHostEntityId, "pReplicatedEntity->GetParentId() == nHostEntityId");

	if (nHostEntityId == INVALID_ENTITYID)
	{
		return;
	}

	CryAutoLock<CIGCriticalSection> streamingLock(m_StreamingLock);

	const cig::phmap_adapter::node_hash_map<EntityId, SStreamingGroupHostData, cig::hash<EntityId>, cig::equal_to<EntityId>, eastl::allocator>::const_iterator itStreamingGroupsTree =
		m_StreamingGroupsPerHost.find(nHostEntityId);
	CRY_ASSERT_MESSAGE(
		itStreamingGroupsTree != m_StreamingGroupsPerHost.end(),
		"itStreamingGroupsTree != m_StreamingGroupsPerHost.end()");

	itStreamingGroupsTree->second.pRadixTree->UpdateObjectFlags(pReplicatedEntity);
}

void CStarHashService::OnStreamingGroupHostChange(
	CigPODWeakPtr<CReplicatedEntity> pReplicatedEntity,
	EntityId nOldZoneHostId,
	EntityId nNewZoneHostId,
	const StarHash& rOldStarHash,
	const StarHash& rNewStarHash)
{
	static_cast<void>(rNewStarHash);

	CRY_ASSERT(pReplicatedEntity.IsValid());
	CRY_ASSERT_MESSAGE(pReplicatedEntity->GetParentId() == nNewZoneHostId, "pReplicatedEntity->GetParentId() == nNewZoneHostId");
	CRY_ASSERT_MESSAGE(pReplicatedEntity->IsStarHashable(), "pReplicatedEntity->IsStarHashable()");

	CryAutoLock<CIGCriticalSection> streamingLock(m_StreamingLock);

	bool bWasStreamedIn = false;
	if (nOldZoneHostId != INVALID_ENTITYID)
	{
		bWasStreamedIn = RemoveFromStarHashTree(pReplicatedEntity, nOldZoneHostId, rOldStarHash);
	}
	else
	{
		bWasStreamedIn = pReplicatedEntity->IsBoundToAnyView();
	}

	if (nNewZoneHostId != INVALID_ENTITYID)
	{
		InsertIntoStarHashTree(pReplicatedEntity, nNewZoneHostId, bWasStreamedIn);
	}
}

void CStarHashService::InsertIntoStarHashTree(
	CigPODWeakPtr<CReplicatedEntity> pReplicatedEntity,
	EntityId nHostEntityId,
	bool bInsertStreamedInState)
{
	CRY_ASSERT(pReplicatedEntity.IsValid());
	CRY_ASSERT_MESSAGE(pReplicatedEntity->GetParentId() == nHostEntityId, "pReplicatedEntity->GetParentId() == nHostEntityId");

	if (nHostEntityId == INVALID_ENTITYID)
	{
		return;
	}

	static size_t s_cachedReservationSize = 0;
	if (s_cachedReservationSize == 0)
	{
		int32_t nReserveMB = CNetCVars::Get().net_star_hash_container_reserve_mb;
		if (nReserveMB < kMinStarHashContainerReserveMB)
		{
			CryWarning(
				VALIDATOR_MODULE_NETWORK,
				VALIDATOR_WARNING,
				"[StarHash] net_star_hash_container_reserve_mb = %d MB too small (min 16 MB), using 16 MB",
				nReserveMB);
			nReserveMB = kMinStarHashContainerReserveMB;
		}
		else if (nReserveMB > kMaxStarHashContainerReserveMB)
		{
			CryWarning(
				VALIDATOR_MODULE_NETWORK,
				VALIDATOR_WARNING,
				"[StarHash] net_star_hash_container_reserve_mb = %d MB too large (max 1024 MB), using 1024 MB",
				nReserveMB);
			nReserveMB = kMaxStarHashContainerReserveMB;
		}

		s_cachedReservationSize = static_cast<size_t>(nReserveMB) << 20;
		CryLog(
			"[StarHash] Container reservation: %d MB (~%zu entities per zone)",
			nReserveMB,
			s_cachedReservationSize / sizeof(SStreamedInReplicatedEntity));
	}

	cig::phmap_adapter::node_hash_map<EntityId, SStreamingGroupHostData, cig::hash<EntityId>, cig::equal_to<EntityId>, eastl::allocator>::iterator itHost =
		m_StreamingGroupsPerHost.find(nHostEntityId);
	if (itHost == m_StreamingGroupsPerHost.end())
	{
		CigPODWeakPtr<CReplicatedEntity> pParentHost = pReplicatedEntity->GetParent();
		SStreamingGroupHostData newHostData;
		newHostData.pRadixTree = std::make_unique<CReplicatedEntityStarHashTree>(pParentHost, &m_previousStarHash);
		newHostData.streamedInReplicatedEntities.Reserve(s_cachedReservationSize, "StreamedInReplicatedEntities");
		newHostData.pHostReplicatedEntity_DebugOnly = pParentHost;

		const std::pair<cig::phmap_adapter::node_hash_map<EntityId, SStreamingGroupHostData, cig::hash<EntityId>, cig::equal_to<EntityId>, eastl::allocator>::iterator, bool> insertRes =
			m_StreamingGroupsPerHost.emplace(nHostEntityId, std::move(newHostData));
		itHost = insertRes.first;

		if (CNetCVars::Get().net_debug_star_hash != 0)
		{
			const char* sHostClassName = pParentHost.IsValid() ? pParentHost->GetEntityClassName() : "Unknown";
			CryLog(
				"[starhash] %s: Add star hash tree - zoneEntityId=%llu",
				sHostClassName,
				static_cast<uint64_t>(nHostEntityId));
		}

		if (pParentHost.IsValid() && pParentHost->GetParentId() != INVALID_ENTITYID && pParentHost->IsStarHashable())
		{
			if (pParentHost->GetStarHashServiceHandle() == CStarHashServiceHandle::INVALID)
			{
				InsertIntoStarHashTree(pParentHost, pParentHost->GetParentId(), pParentHost->IsBoundToAnyView());
			}

			const cig::phmap_adapter::node_hash_map<EntityId, SStreamingGroupHostData, cig::hash<EntityId>, cig::equal_to<EntityId>, eastl::allocator>::iterator itGrandparentHost =
				m_StreamingGroupsPerHost.find(pParentHost->GetParentId());
			CRY_ASSERT(itGrandparentHost != m_StreamingGroupsPerHost.end());

			itGrandparentHost->second.pRadixTree->UpdateCachedChildStreamingGroupHostData(
				pParentHost,
				itGrandparentHost->second.streamedInReplicatedEntities,
				&itHost->second);
		}
	}

	const Vec3_tpl<double> vPosition = pReplicatedEntity->GetTransform().Get().t;
	const double fStreamingGroupRadius = pReplicatedEntity->GetStreamingGroupRadius().Get();

	itHost->second.pRadixTree->Insert(
		m_StreamingGroupsPerHost,
		pReplicatedEntity,
		vPosition,
		fStreamingGroupRadius,
		~0u);

	if (bInsertStreamedInState)
	{
		itHost->second.pRadixTree->AddStreamedInState_InsertIntoStarHashTree(
			m_StreamingGroupsPerHost,
			pReplicatedEntity,
			itHost->second.streamedInReplicatedEntities);
	}
}

bool CStarHashService::RemoveFromStarHashTree(
	CigPODWeakPtr<CReplicatedEntity> pReplicatedEntity,
	EntityId nHostEntityId,
	const StarHash& rStarHash)
{
	CRY_ASSERT(pReplicatedEntity.IsValid());

	const cig::phmap_adapter::node_hash_map<EntityId, SStreamingGroupHostData, cig::hash<EntityId>, cig::equal_to<EntityId>, eastl::allocator>::iterator itHost =
		m_StreamingGroupsPerHost.find(nHostEntityId);
	CRY_ASSERT(itHost != m_StreamingGroupsPerHost.end());

	SStreamingGroupHostData& rHostData = itHost->second;
	const bool bWasStreamedIn = rHostData.pRadixTree->RemoveFromStreamedInState(
		pReplicatedEntity,
		rHostData.streamedInReplicatedEntities);

	if (pReplicatedEntity->IsUnstreamable())
	{
		m_previousStarHash.erase(pReplicatedEntity->GetEntityId());
	}

	const Sphere_tpl<double> oldObjectSphere = rHostData.pRadixTree->GetObjectSphere();
	const bool bRemoved = rHostData.pRadixTree->Remove_Recursive(
		rHostData.pRadixTree->GetRoot(),
		pReplicatedEntity,
		rStarHash,
		nullptr);
	CRY_ASSERT(bRemoved);

	const Sphere_tpl<double> newObjectSphere = rHostData.pRadixTree->GetObjectSphere();
	if (newObjectSphere.center.x != oldObjectSphere.center.x
		|| newObjectSphere.center.y != oldObjectSphere.center.y
		|| newObjectSphere.center.z != oldObjectSphere.center.z
		|| newObjectSphere.radius != oldObjectSphere.radius)
	{
		rHostData.pRadixTree->OnUnstreamableHostBoundsChanged(m_StreamingGroupsPerHost, oldObjectSphere);
	}

	if (rHostData.pRadixTree->GetObjectCount() == 0)
	{
		CigPODWeakPtr<CReplicatedEntity> pHostEntity = rHostData.pRadixTree->GetHostReplicatedEntity();
		if (pHostEntity.IsValid() && pHostEntity->GetParentId() != INVALID_ENTITYID && pHostEntity->IsStarHashable())
		{
			const cig::phmap_adapter::node_hash_map<EntityId, SStreamingGroupHostData, cig::hash<EntityId>, cig::equal_to<EntityId>, eastl::allocator>::iterator itParentHost =
				m_StreamingGroupsPerHost.find(pHostEntity->GetParentId());
			if (itParentHost != m_StreamingGroupsPerHost.end())
			{
				itParentHost->second.pRadixTree->ClearCachedChildStreamingGroupHostData(
					pHostEntity,
					itParentHost->second.streamedInReplicatedEntities,
					&rHostData);
			}
		}

		const cig::phmap_adapter::node_hash_map<EntityId, SStreamingGroupHostData, cig::hash<EntityId>, cig::equal_to<EntityId>, eastl::allocator>::iterator it = itHost;
		CRY_ASSERT_MESSAGE(
			it->second.nRefCount_ChildStreamingGroupHostData == 0,
			"A parent still has a pointer to a group data that is being deleted. refCount=%u, entityId=%llu, entityName=%s, entityClass=%s, hostId=%lluhostName=%s, hostClass=%s",
			it->second.nRefCount_ChildStreamingGroupHostData,
			static_cast<uint64_t>(pReplicatedEntity->GetEntityId()),
			pReplicatedEntity->GetName(),
			pReplicatedEntity->GetEntityClassName(),
			static_cast<uint64_t>(it->second.pHostReplicatedEntity_DebugOnly->GetEntityId()),
			it->second.pHostReplicatedEntity_DebugOnly->GetName(),
			it->second.pHostReplicatedEntity_DebugOnly->GetEntityClassName());

		if (CNetCVars::Get().net_debug_star_hash != 0)
		{
			const char* sHostClassName = pHostEntity.IsValid() ? pHostEntity->GetEntityClassName() : "Unknown";
			CryLogAlways(
				"[starhash] %s: Remove star hash tree - zoneEntityId=%llu",
				sHostClassName,
				static_cast<uint64_t>(nHostEntityId));
		}

		m_StreamingGroupsPerHost.erase(itHost);
	}

	return bWasStreamedIn;
}

void CStarHashService::UpdateClientBindCulling(
	const eastl::span<SStarHashServiceQueryBubble>& arrQueryBubbles,
	const eastl::span<SConnectionId>& arrBubbleConnectionIds,
	CReplicationModel* pReplicationModel,
	const CCigBitSet<1024>& allEntitiesBitSet,
	const CCigBitSet<1024>& unprocessedConnectionBitset)
{
	CIG_PROFILE_SCOPE("CStarHashService::UpdateClientBindCulling");
	CIG_PROFILE_TAG("Total Queries:", static_cast<int>(arrQueryBubbles.size()));

	CRY_ASSERT(pReplicationModel != nullptr);

	CryAutoLock<CIGCriticalSection> streamingLock(m_StreamingLock);

	{
		CryAutoLock<CIGCriticalSection> dynamicObjectLock(m_DynamicObjectListLock);
		m_mapBubbleHostToDynamicObjectList.clear();
	}

	const bool bLocalConnectionIdReadyForStreaming =
		pReplicationModel->HasConnectionIdReadyForStreaming(SConnectionId::LocalGameConnectionId());

	if (!arrQueryBubbles.empty())
	{
		{
			CIG_PROFILE_SCOPE("Sort World Space Queries");
			std::sort(
				arrQueryBubbles.begin(),
				arrQueryBubbles.end(),
				[](const SStarHashServiceQueryBubble& rA, const SStarHashServiceQueryBubble& rB) -> bool
				{
					if (rA.solarSystemRoot != rB.solarSystemRoot)
					{
						return rA.solarSystemRoot < rB.solarSystemRoot;
					}
					if (rA.nBubbleHost != rB.nBubbleHost)
					{
						return rA.nBubbleHost < rB.nBubbleHost;
					}
					if (rA.eKind != rB.eKind)
					{
						return rA.eKind < rB.eKind;
					}
					return rA.nConnectionRangeStart < rB.nConnectionRangeStart;
				});
		}

		std::vector<std::unique_ptr<SBackgroundWorkState>, TempAllocator<std::unique_ptr<SBackgroundWorkState>>> arrWaitStates;
		const size_t nTotalBubbles = arrQueryBubbles.size();
		size_t nBatchStart = 0;

		while (nBatchStart < nTotalBubbles)
		{
			const EntityId batchSolarSystemRoot = arrQueryBubbles[nBatchStart].solarSystemRoot;
			size_t nBatchEnd = nBatchStart + 1;
			while (nBatchEnd < nTotalBubbles
				&& (nBatchEnd - nBatchStart) < kMaxBubblesPerJobBatch
				&& arrQueryBubbles[nBatchEnd].solarSystemRoot == batchSolarSystemRoot)
			{
				++nBatchEnd;
			}

			const cig::phmap_adapter::node_hash_map<EntityId, SStreamingGroupHostData, cig::hash<EntityId>, cig::equal_to<EntityId>, eastl::allocator>::iterator itRootHost =
				m_StreamingGroupsPerHost.find(batchSolarSystemRoot);
			if (itRootHost != m_StreamingGroupsPerHost.end())
			{
				SStreamingGroupHostData* const pRootHostData = &itRootHost->second;
				const eastl::span<SStarHashServiceQueryBubble> batchSpan =
					arrQueryBubbles.subspan(nBatchStart, nBatchEnd - nBatchStart);

				arrWaitStates.emplace_back(std::make_unique<SBackgroundWorkState>());

				SBackgroundJob findInRangeStreamingGroups;
				findInRangeStreamingGroups.pWaitState = arrWaitStates.back().get();
				findInRangeStreamingGroups.eSubSystem = PROFILE_NETWORK;
				findInRangeStreamingGroups.sJobName = "Find in range Streaming Groups";
				findInRangeStreamingGroups.ePriority = static_cast<JobManager::EPriority>(0);
				findInRangeStreamingGroups.bRunAsBackgroundJob =
					gEnv->bIsService || (CNetCVars::Get().net_star_hash_query_run_on_multiple_cores != 0);
				static SBackgroundJobRefillQueue* s_refillQueue = nullptr;
				if (s_refillQueue == nullptr)
				{
					gEnv->pJobManager->RegisterRefillQueue(&s_refillQueue);
				}
				findInRangeStreamingGroups.pFunctor.pRefillQueue = s_refillQueue;
				findInRangeStreamingGroups.pFunctor.pFunctor =
					[this, bLocalConnectionIdReadyForStreaming, pRootHostData, batchSpan, &arrBubbleConnectionIds]() -> void
					{
						SBubbleCullingInfo_AVX bubbleCullingInfoAVX;
						double arrCenterX[4]{ 0.0, 0.0, 0.0, 0.0 };
						double arrCenterY[4]{ 0.0, 0.0, 0.0, 0.0 };
						double arrCenterZ[4]{ 0.0, 0.0, 0.0, 0.0 };
						double arrRadius[4]{ -1.0, -1.0, -1.0, -1.0 };
						EntityId arrInstanceIds[8]{};

						std::memset(&bubbleCullingInfoAVX, 0, sizeof(bubbleCullingInfoAVX));

						const bool bTrackDynamicObjects =
							(CNetCVars::Get().net_star_hash_track_and_dump_dynamic_objects != 0);

						for (size_t lane = 0; lane < batchSpan.size(); ++lane)
						{
							const SStarHashServiceQueryBubble& rBubble = batchSpan[lane];
							arrCenterX[lane] = rBubble.vStreamingPosition.x;
							arrCenterY[lane] = rBubble.vStreamingPosition.y;
							arrCenterZ[lane] = rBubble.vStreamingPosition.z;
							arrRadius[lane] = rBubble.fRadius;
							bubbleCullingInfoAVX.arrConnectionRangeStart[lane] = rBubble.nConnectionRangeStart;
							bubbleCullingInfoAVX.arrConnectionRangeEnd[lane] = rBubble.nConnectionRangeEnd;
							arrInstanceIds[lane * 2 + 0] = rBubble.nStreamInInstanceEntityIds[0];
							arrInstanceIds[lane * 2 + 1] = rBubble.nStreamInInstanceEntityIds[1];

							if (rBubble.eKind == SStarHashServiceQueryBubble::PROJECTED_SIZE)
							{
								bubbleCullingInfoAVX.nProjectedSizeCullingMask |= (1u << lane);
							}
							else if (rBubble.eKind == SStarHashServiceQueryBubble::SPHERE)
							{
								bubbleCullingInfoAVX.nSphereCullingMask |= (1u << lane);
							}

							if (bTrackDynamicObjects)
							{
								CryAutoLock<CIGCriticalSection> dynamicObjectLock(m_DynamicObjectListLock);
								bubbleCullingInfoAVX.pDynamicObjectStreamingInfos[lane] =
									&m_mapBubbleHostToDynamicObjectList[rBubble.nBubbleHost];
							}
						}

						bubbleCullingInfoAVX.bubble_center_zs_x = _mm256_loadu_pd(arrCenterX);
						bubbleCullingInfoAVX.bubble_center_zs_y = _mm256_loadu_pd(arrCenterY);
						bubbleCullingInfoAVX.bubble_center_zs_z = _mm256_loadu_pd(arrCenterZ);
						bubbleCullingInfoAVX.bubble_radius = _mm256_loadu_pd(arrRadius);
						std::memcpy(bubbleCullingInfoAVX.arrStreamInInstanceEntityIds, arrInstanceIds, sizeof(arrInstanceIds));

						SInterlockedLinkedListEntry* const pRawEntry = CryInterlockedPopEntrySList(&m_DynamicObjectAllocatorPool);
						SDynamicObjectAllocatorPoolEntry* pAllocatorEntry = (pRawEntry != nullptr)
							? reinterpret_cast<SDynamicObjectAllocatorPoolEntry*>(pRawEntry)
							: new SDynamicObjectAllocatorPoolEntry();

						pAllocatorEntry->bumpAllocator.Reset();

						UpdateClientBindCulling_RecurseHosts(
							bLocalConnectionIdReadyForStreaming,
							pRootHostData,
							bubbleCullingInfoAVX,
							0,
							nullptr,
							arrBubbleConnectionIds,
							pAllocatorEntry->bumpAllocator);

						pAllocatorEntry->bumpAllocator.Reset();
						CryInterlockedPushEntrySList(&m_DynamicObjectAllocatorPool, &pAllocatorEntry->next);
					};

				gEnv->pJobManager->SubmitBackgroundWork(&findInRangeStreamingGroups);
			}

			nBatchStart = nBatchEnd;
		}

		for (const std::unique_ptr<SBackgroundWorkState>& pWaitState : arrWaitStates)
		{
			if (pWaitState->m_pWorkItem != nullptr)
			{
				gEnv->pJobManager->WaitForBackgroundJob(pWaitState->m_pWorkItem, pWaitState->m_nSalt, __FUNCSIG__);
			}
		}
	}

	if (CNetCVars::Get().net_star_hash_track_and_dump_dynamic_objects != 0)
	{
		DumpDynamicObjectStreamingCapture(arrQueryBubbles);
	}

	eastl::vector<SStreamingGroupHostData*> arrHostDatas;
	arrHostDatas.reserve(m_StreamingGroupsPerHost.size());
	for (cig::phmap_adapter::node_hash_map<EntityId, SStreamingGroupHostData, cig::hash<EntityId>, cig::equal_to<EntityId>, eastl::allocator>::iterator it =
			m_StreamingGroupsPerHost.begin();
		it != m_StreamingGroupsPerHost.end();
		++it)
	{
		arrHostDatas.push_back(&it->second);
	}

	const CCigBitSet<1024> preservedConnectionsMask = allEntitiesBitSet | unprocessedConnectionBitset;

	pReplicationModel->BeginDGSAssignmentPhase();

	CNetScheduler& rScheduler = CNetwork::Get()->GetScheduler();
	rScheduler.QueueParallelFor(
		CNetScheduler::ESchedulerPhase::ProcessStarHashEntityUpdates,
		arrHostDatas.size(),
		[&arrHostDatas, pReplicationModel, &preservedConnectionsMask, &unprocessedConnectionBitset](size_t startIndex, size_t endIndex) -> void
		{
			CIG_PROFILE_SCOPE("Process StarHash Groups");

			for (size_t hostIdx = startIndex; hostIdx < endIndex; ++hostIdx)
			{
				SStreamingGroupHostData* const pHostData = arrHostDatas[hostIdx];
				CIGThreadSafeObjectContainer<SStreamedInReplicatedEntity>& rEntities = pHostData->streamedInReplicatedEntities;
				size_t nCount = rEntities.Size();
				size_t nIdx = 0;

				while (nIdx < nCount)
				{
					SStreamedInReplicatedEntity& rEntityEntry = rEntities[nIdx];
					const CigPODWeakPtr<CReplicatedEntity> pRepEnt = rEntityEntry.pReplicatedEntity;

					if (!pRepEnt.IsValid())
					{
						if (nIdx + 1 < nCount)
						{
							rEntities[nIdx] = rEntities[nCount - 1];
						}
						rEntities.PopBack();
						--nCount;
						continue;
					}

					CCigBitSet<1024> finalBinds = rEntityEntry.accumulateBoundViews;
					CRY_ASSERT_MESSAGE(
						!finalBinds.Intersects(unprocessedConnectionBitset),
						"finalBinds.Intersects(unprocessedConnectionBitset) == false");

					finalBinds |= (pRepEnt->GetBoundViews() & preservedConnectionsMask);

					const bool bStreamedIn = rEntityEntry.bIsStreamedIn;
					pReplicationModel->ProcessStarHashResult(pRepEnt, bStreamedIn, finalBinds);

					if (!bStreamedIn)
					{
						pRepEnt->SetStarHashStreamedInIndex(~0u);
						if (nIdx + 1 < nCount)
						{
							rEntities[nIdx] = rEntities[nCount - 1];
							SStreamedInReplicatedEntity& rMovedEntry = rEntities[nIdx];
							if (rMovedEntry.pReplicatedEntity.IsValid())
							{
								rMovedEntry.pReplicatedEntity->SetStarHashStreamedInIndex(static_cast<uint32_t>(nIdx));
							}
						}
						rEntities.PopBack();
						--nCount;
					}
					else
					{
						rEntityEntry.accumulateBoundViews.Reset();
						rEntityEntry.bIsStreamedIn = false;
						++nIdx;
					}
				}
			}
		});

	rScheduler.BlockingRunPhase(CNetScheduler::ESchedulerPhase::ProcessStarHashEntityUpdates);
	pReplicationModel->EndDGSAssignmentPhase();
}

void CStarHashService::UpdateClientBindCulling_RecurseHosts(
	const bool bLocalConnectionIdReadyForStreaming,
	SStreamingGroupHostData* pStreamingGroupHostData,
	const SBubbleCullingInfo_AVX& rBubbleCullingInfoAVX,
	const size_t nDynamicObjectCount,
	const SDynamicObjectEntry* arrDynamicObjects,
	const eastl::span<SConnectionId>& arrBubbleConnectionIds,
	CIGThreadSafeContainer& rDynamicObjectAllocator)
{
	if (pStreamingGroupHostData == nullptr || pStreamingGroupHostData->pRadixTree == nullptr)
	{
		return;
	}

	const SEntityStreamingConstants& rStreamingConstants = gEnv->pSystem->GetEntityStreamingConstants();
	const SConnectionId localGameConnectionId = SConnectionId::LocalGameConnectionId();
	const uint16_t nLocalConnIndex = localGameConnectionId.GetIndex();

	const CReplicatedEntityStarHashTree::SQuery query{
		(CNetCVars::Get().net_star_hash_use_dynamic_object_culling != 0),
		&m_StreamingGroupsPerHost,
		&pStreamingGroupHostData->streamedInReplicatedEntitiesLock,
		&pStreamingGroupHostData->streamedInReplicatedEntities,
		&arrBubbleConnectionIds,
		nLocalConnIndex >> 6,
		nLocalConnIndex & 63,
		bLocalConnectionIdReadyForStreaming,
		static_cast<double>(rStreamingConstants.fMinimumDistance) * static_cast<double>(rStreamingConstants.fMinimumDistance),
		kStarHashProjectionConstant,
		kStarHashHysteresisFactor,
		static_cast<double>(rStreamingConstants.fMinProjectedSize),
		&m_DynamicObjectListLock,
		&rBubbleCullingInfoAVX,
		(CNetCVars::Get().net_star_hash_prevent_dynamic_objects_chaining != 0),
		static_cast<double>(CNetCVars::Get().net_star_hash_max_dynamic_objects_streaming_radius),
		(CNetCVars::Get().net_star_hash_use_instance_culling != 0),
		[this, bLocalConnectionIdReadyForStreaming, &rBubbleCullingInfoAVX, &arrBubbleConnectionIds](
			SStreamingGroupHostData* pSubHostData,
			uint32_t nObjDirectMask,
			uint32_t nDynBubbleMask,
			__m256d localX,
			__m256d localY,
			__m256d localZ,
			uint64_t nSubDynObjectCount,
			const SDynamicObjectEntry* arrSubDynamicObjects,
			CIGThreadSafeContainer& rSubAllocator) -> void
		{
			const uint32_t nCombinedMask = nObjDirectMask | nDynBubbleMask;
			SBubbleCullingInfo_AVX subBubbleInfo = rBubbleCullingInfoAVX;
			subBubbleInfo.bubble_center_zs_x = localX;
			subBubbleInfo.bubble_center_zs_y = localY;
			subBubbleInfo.bubble_center_zs_z = localZ;
			subBubbleInfo.nProjectedSizeCullingMask = rBubbleCullingInfoAVX.nProjectedSizeCullingMask & nCombinedMask;
			subBubbleInfo.nSphereCullingMask = rBubbleCullingInfoAVX.nSphereCullingMask & nCombinedMask;

			if (subBubbleInfo.nProjectedSizeCullingMask != 0 || subBubbleInfo.nSphereCullingMask != 0)
			{
				UpdateClientBindCulling_RecurseHosts(
					bLocalConnectionIdReadyForStreaming,
					pSubHostData,
					subBubbleInfo,
					static_cast<size_t>(nSubDynObjectCount),
					arrSubDynamicObjects,
					arrBubbleConnectionIds,
					rSubAllocator);
			}
		}
	};

	CReplicatedEntityStarHashTree* const pTree = pStreamingGroupHostData->pRadixTree.get();
	pTree->QueryObjects_Recursive(
		pTree->GetRoot(),
		query,
		nDynamicObjectCount,
		arrDynamicObjects,
		rDynamicObjectAllocator);
}

void CStarHashService::DumpDynamicObjectStreamingCapture(const eastl::span<SStarHashServiceQueryBubble>& arrQueryBubbles) const
{
	const cigFileIO_Handle fileHandle = cigFileIO_OpenFile("DynamicObjectEntityStreaming.txt", 34);
	if (!cigFileIO_FileOK(fileHandle))
	{
		return;
	}

	char szLineBuffer[1024];

	for (cig::phmap_adapter::node_hash_map<EntityId, eastl::vector_map<CigPODWeakPtr<CReplicatedEntity>, eastl::vector<CigPODWeakPtr<CReplicatedEntity>>, cig::less<CigPODWeakPtr<CReplicatedEntity>>>, cig::hash<EntityId>, cig::equal_to<EntityId>, eastl::allocator>::const_iterator itHost =
			m_mapBubbleHostToDynamicObjectList.begin();
		itHost != m_mapBubbleHostToDynamicObjectList.end();
		++itHost)
	{
		const EntityId bubbleHostId = itHost->first;
		const eastl::vector_map<CigPODWeakPtr<CReplicatedEntity>, eastl::vector<CigPODWeakPtr<CReplicatedEntity>>, cig::less<CigPODWeakPtr<CReplicatedEntity>>>& rDynMap =
			itHost->second;

		const char* sHostName = "Unknown";
		const cig::phmap_adapter::node_hash_map<EntityId, SStreamingGroupHostData, cig::hash<EntityId>, cig::equal_to<EntityId>, eastl::allocator>::const_iterator itGroupHost =
			m_StreamingGroupsPerHost.find(bubbleHostId);
		if (itGroupHost != m_StreamingGroupsPerHost.end() && itGroupHost->second.pHostReplicatedEntity_DebugOnly.IsValid())
		{
			sHostName = itGroupHost->second.pHostReplicatedEntity_DebugOnly->GetEntityClassName();
		}

		const int nHeaderLen = std::snprintf(
			szLineBuffer,
			sizeof(szLineBuffer),
			"\nBubble Host: %s (%llu dynamic objects)",
			sHostName,
			static_cast<uint64_t>(rDynMap.size()));
		if (nHeaderLen > 0)
		{
			cigFileIO_WriteFile(fileHandle, szLineBuffer, static_cast<size_t>(nHeaderLen));
		}

		for (const SStarHashServiceQueryBubble& rBubble : arrQueryBubbles)
		{
			if (rBubble.nBubbleHost == bubbleHostId)
			{
				const char* sKindName = (rBubble.eKind == SStarHashServiceQueryBubble::PROJECTED_SIZE) ? "Projected" : "Sphere";
				const int nBubbleLen = std::snprintf(
					szLineBuffer,
					sizeof(szLineBuffer),
					", %.2fm (%s)",
					rBubble.fRadius,
					sKindName);
				if (nBubbleLen > 0)
				{
					cigFileIO_WriteFile(fileHandle, szLineBuffer, static_cast<size_t>(nBubbleLen));
				}
			}
		}

		for (eastl::vector_map<CigPODWeakPtr<CReplicatedEntity>, eastl::vector<CigPODWeakPtr<CReplicatedEntity>>, cig::less<CigPODWeakPtr<CReplicatedEntity>>>::const_iterator itDyn =
				rDynMap.begin();
			itDyn != rDynMap.end();
			++itDyn)
		{
			const CigPODWeakPtr<CReplicatedEntity> pDynEntity = itDyn->first;
			const eastl::vector<CigPODWeakPtr<CReplicatedEntity>>& rStreamedObjects = itDyn->second;
			const char* sDynName = pDynEntity.IsValid() ? pDynEntity->GetEntityClassName() : "Invalid";
			const double fDynRadius = pDynEntity.IsValid() ? pDynEntity->GetStreamingGroupRadius().Get() : 0.0;

			const int nDynLen = std::snprintf(
				szLineBuffer,
				sizeof(szLineBuffer),
				"\n\tDynamic Object: %s - %.2fm radius (%llu streamed-in objects)",
				sDynName,
				fDynRadius,
				static_cast<uint64_t>(rStreamedObjects.size()));
			if (nDynLen > 0)
			{
				cigFileIO_WriteFile(fileHandle, szLineBuffer, static_cast<size_t>(nDynLen));
			}

			for (const CigPODWeakPtr<CReplicatedEntity> pStreamedObj : rStreamedObjects)
			{
				const char* sObjName = pStreamedObj.IsValid() ? pStreamedObj->GetEntityClassName() : "Invalid";
				const double fObjRadius = pStreamedObj.IsValid() ? pStreamedObj->GetStreamingGroupRadius().Get() : 0.0;

				const int nObjLen = std::snprintf(
					szLineBuffer,
					sizeof(szLineBuffer),
					"\n\t\t%s - %.2fm radius",
					sObjName,
					fObjRadius);
				if (nObjLen > 0)
				{
					cigFileIO_WriteFile(fileHandle, szLineBuffer, static_cast<size_t>(nObjLen));
				}
			}
		}
	}

	cigFileIO_CloseFile(fileHandle);
}
