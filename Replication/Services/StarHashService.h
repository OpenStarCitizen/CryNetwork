#pragma once

#include <cstdint>
#include <memory>
#include <EASTL/span.h>
#include <EASTL/vector.h>
#include <EASTL/vector_map.h>

#include "CigBitSet.h"
#include "CryCore/Containers/phmap_adapter.h"
#include "CryCore/Memory/CigPODWeakPtr.h"
#include "CryEntitySystem/IEntity.h"
#include "CryMath/Cry_Geo.h"
#include "CryMath/StarHash.h"
#include "Gateway/ConnectionIdManager.h"
#include "Multithreading/CigCriticalSection.h"
#include "Multithreading/CigInterlockedLinkedList.h"
#include "Multithreading/CigThreadSafeContainer.h"
#include "Services/StarHashTree.h"

class CReplicatedEntity;
class CReplicationModel;
struct SBubbleCullingInfo_AVX;

struct CStarHashServiceHandle
{
	uint16_t hNode = 0xFFFFu;
	uint16_t nObjectPos = 0xFFFFu;

	static const CStarHashServiceHandle INVALID;

	bool IsValid() const
	{
		return hNode != 0xFFFFu && nObjectPos != 0xFFFFu;
	}

	bool operator==(const CStarHashServiceHandle& other) const
	{
		return hNode == other.hNode && nObjectPos == other.nObjectPos;
	}

	bool operator!=(const CStarHashServiceHandle& other) const
	{
		return !(*this == other);
	}
};

inline const CStarHashServiceHandle CStarHashServiceHandle::INVALID{};

struct SStreamedInReplicatedEntity
{
	CigPODWeakPtr<CReplicatedEntity> pReplicatedEntity;
	CCigBitSet<1024> accumulateBoundViews;
	SStreamingGroupHostData* pChildStreamingGroupHostData = nullptr;
	bool bIsStreamedIn = false;
	bool bIsStreamingGroupHost = false;
	bool bIsUnstreamable = false;
};

struct SStreamingGroupHostData
{
	SStreamingGroupHostData() = default;
	SStreamingGroupHostData(SStreamingGroupHostData&& other) noexcept;
	~SStreamingGroupHostData();

	SStreamingGroupHostData(const SStreamingGroupHostData&) = delete;
	SStreamingGroupHostData& operator=(const SStreamingGroupHostData&) = delete;
	SStreamingGroupHostData& operator=(SStreamingGroupHostData&&) = delete;

	std::unique_ptr<CReplicatedEntityStarHashTree> pRadixTree;
	CIGCriticalSection_NonRecursive streamedInReplicatedEntitiesLock;
	CIGThreadSafeObjectContainer<SStreamedInReplicatedEntity> streamedInReplicatedEntities;
	uint32_t nRefCount_ChildStreamingGroupHostData = 0;
	CigPODWeakPtr<CReplicatedEntity> pHostReplicatedEntity_DebugOnly;
};

struct SStarHashServiceQueryBubble
{
	enum EKind : int32_t
	{
		PROJECTED_SIZE = 0,
		SPHERE = 1,
	};

	StarHash starHash;
	EntityId solarSystemRoot = INVALID_ENTITYID;
	Vec3_tpl<double> vStreamingPosition{ 0.0, 0.0, 0.0 };
	double fRadius = 0.0;
	uint32_t nConnectionRangeStart = 0;
	uint32_t nConnectionRangeEnd = 0;
	EKind eKind = PROJECTED_SIZE;
	EntityId nBubbleHost = INVALID_ENTITYID;
	EntityId nStreamInInstanceEntityIds[2]{};
};

class CStarHashService
{
public:
	struct SDynamicObjectAllocatorPoolEntry
	{
		SInterlockedLinkedListEntry next{};
		CIGThreadSafeContainer bumpAllocator;
	};

	static CStarHashService* Create(bool enabled, bool bTimeSlicingEnabled);
	~CStarHashService();

	void OnStreamingGroupCreated(
		CigPODWeakPtr<CReplicatedEntity> pReplicatedEntity,
		EntityId nHostEntityId,
		const StarHash& rStarHash);

	void OnStreamingGroupDestroyed(
		CigPODWeakPtr<CReplicatedEntity> pReplicatedEntity,
		EntityId nHostEntityId,
		const StarHash& rStarHash);

	void OnStarHashChanged(
		CigPODWeakPtr<CReplicatedEntity> pReplicatedEntity,
		EntityId nHostEntityId,
		const StarHash& rOldStarHash,
		const StarHash& rNewStarHash);

	void OnFlagsChanged(
		CigPODWeakPtr<CReplicatedEntity> pReplicatedEntity,
		EntityId nHostEntityId);

	void OnStreamingGroupHostChange(
		CigPODWeakPtr<CReplicatedEntity> pReplicatedEntity,
		EntityId nOldZoneHostId,
		EntityId nNewZoneHostId,
		const StarHash& rOldStarHash,
		const StarHash& rNewStarHash);

	void UpdateClientBindCulling(
		const eastl::span<SStarHashServiceQueryBubble>& arrQueryBubbles,
		const eastl::span<SConnectionId>& arrBubbleConnectionIds,
		CReplicationModel* pReplicationModel,
		const CCigBitSet<1024>& allEntitiesBitSet,
		const CCigBitSet<1024>& unprocessedConnectionBitset);

	void DumpDynamicObjectStreamingCapture(const eastl::span<SStarHashServiceQueryBubble>& arrQueryBubbles) const;

private:
	explicit CStarHashService(bool bTimeSlicingEnabled);

	void InsertIntoStarHashTree(
		CigPODWeakPtr<CReplicatedEntity> pReplicatedEntity,
		EntityId nHostEntityId,
		bool bInsertStreamedInState);

	bool RemoveFromStarHashTree(
		CigPODWeakPtr<CReplicatedEntity> pReplicatedEntity,
		EntityId nHostEntityId,
		const StarHash& rStarHash);

	void UpdateClientBindCulling_RecurseHosts(
		const bool bLocalConnectionIdReadyForStreaming,
		SStreamingGroupHostData* pStreamingGroupHostData,
		const SBubbleCullingInfo_AVX& rBubbleCullingInfoAVX,
		const size_t nDynamicObjectCount,
		const SDynamicObjectEntry* arrDynamicObjects,
		const eastl::span<SConnectionId>& arrBubbleConnectionIds,
		CIGThreadSafeContainer& rDynamicObjectAllocator);

	CIGCriticalSection m_StreamingLock;
	cig::phmap_adapter::node_hash_map<EntityId, SStreamingGroupHostData, cig::hash<EntityId>, cig::equal_to<EntityId>, eastl::allocator> m_StreamingGroupsPerHost;
	SInterlockedLinkedListHeader m_DynamicObjectAllocatorPool;
	CIGCriticalSection m_DynamicObjectListLock;
	cig::phmap_adapter::node_hash_map<EntityId, eastl::vector_map<CigPODWeakPtr<CReplicatedEntity>, eastl::vector<CigPODWeakPtr<CReplicatedEntity>>, cig::less<CigPODWeakPtr<CReplicatedEntity>>>, cig::hash<EntityId>, cig::equal_to<EntityId>, eastl::allocator> m_mapBubbleHostToDynamicObjectList;
	cig::phmap_adapter::node_hash_map<EntityId, StarHash, cig::hash<EntityId>, cig::equal_to<EntityId>, eastl::allocator> m_previousStarHash;
	const bool m_bTimeSlicingEnabled;
};
