#pragma once

#include <cstdint>
#include <immintrin.h>
#include <memory>
#include <utility>
#include <vector>
#include <EASTL/span.h>
#include <EASTL/vector.h>

#include "CryCore/Containers/phmap_adapter.h"
#include "CryCore/Function/CigFixedSizeFunction.h"
#include "CryCore/Memory/CigPODWeakPtr.h"
#include "CryEntitySystem/IEntity.h"
#include "CryMath/Cry_Geo.h"
#include "CryMath/StarHash.h"
#include "Gateway/ConnectionIdManager.h"
#include "Multithreading/CigCriticalSection.h"
#include "Multithreading/CigThreadSafeContainer.h"
#include "Services/BubbleCullingInfo.h"

class CReplicatedEntity;
class CStarHashService;
struct SStreamedInReplicatedEntity;
struct SStreamingGroupHostData;

struct SDynamicObjectEntry
{
	CigPODWeakPtr<CReplicatedEntity> pReplicatedEntity;
	Sphere_tpl<double> cullingSpheres;
	int cullingConnectionIds;
};

bool CompareStarHash(const StarHash& rA, const StarHash& rB, const size_t nLevel);

class CReplicatedEntityStarHashTree
{
public:
	enum class NodeH : int16_t
	{
		INVALID = -1,
	};

	enum
	{
		NEAR_NODE_LEVEL = 14,
		NEAR_NODE_OBJECT_LIMIT = 256,
	};

	struct alignas(2) SNode_Cold
	{
		enum : uint16_t
		{
			AXIS_DEFINING_NODE_MARKER = 0x8000,
			INVALID_AXIS_DEFINING_OBJECT = 0xFFFF,
		};

		StarHash GetStarHash() const;

		uint64_t nChildMask;
		AABB_tpl<double> cellBounds;
		AABB_tpl<double> objectBounds;
		uint16_t arrAxisDefiningObjects[6];
		uint8_t nLevel;
		uint8_t nSpatialIdx;
		uint8_t nNodeWasSplit;
	};

	struct alignas(4) SNode_ObjectsHeader
	{
		enum
		{
			GROW_STEP = 8,
		};

		struct SEntry
		{
			double x;
			double y;
			double z;
			double radius;
			EntityId nEntityId;
			uint32_t nStreamedInStateIdx;
			uint32_t nEntityFlags;
			bool bIsDynamicObject;
		};

		uint16_t nCapacity;
		uint16_t nObjectCount;
		uint16_t nDynamicObjectCount;
	};

	struct SNode_Hot
	{
		enum
		{
			INPLACE_LIMIT = 3,
		};

		double center_x;
		double center_y;
		double center_z;
		double radius;
		union
		{
			uint64_t arrChildrenU;
			struct
			{
				uint16_t padding;
				NodeH arrChildren_Internal[INPLACE_LIMIT];
			};
		};
		SNode_ObjectsHeader* arrObjects;
	};

	struct SQuery
	{
		bool bUseDynamicObjectCulling;
		cig::phmap_adapter::node_hash_map<EntityId, SStreamingGroupHostData, cig::hash<EntityId>, cig::equal_to<EntityId>, eastl::allocator>* rStreamingGroupsPerHost;
		CIGCriticalSection_NonRecursive* rStreamedInReplicatedEntitiesLock;
		CIGThreadSafeObjectContainer<SStreamedInReplicatedEntity>* rStreamedInReplicatedEntities;
		const eastl::span<SConnectionId>* rBubbleConnectionIds;
		uint32_t nLocalConnectionSlot;
		uint32_t nLocalConnectionBit;
		bool bLocalConnectionIdReadyForStreaming;
		const double fMinRadiusSq;
		const double fInRangeFOVScaleSq;
		const double fInRangeLeaveViewRatioScaleSq;
		const double fInRangeMinNormalizedRadiusSq;
		CIGCriticalSection* rDynamicObjectListLock;
		const SBubbleCullingInfo_AVX* rBubbleCullingInfoAVX;
		const bool bPreventDynamicObjectChaining;
		const double fDynamicObjectMaxStreamingRadius;
		const bool bUseInstanceCulling;
		CigFixedSizeFunction<128, 0, void(SStreamingGroupHostData*, uint32_t, uint32_t, __m256d, __m256d, __m256d, uint64_t, const SDynamicObjectEntry*, CIGThreadSafeContainer&)> cullSubHostFunctor;
	};

	CReplicatedEntityStarHashTree(
		CigPODWeakPtr<CReplicatedEntity> pHostReplicatedEntity,
		cig::phmap_adapter::node_hash_map<EntityId, StarHash, cig::hash<EntityId>, cig::equal_to<EntityId>, eastl::allocator>* pPreviousStarHash);

	~CReplicatedEntityStarHashTree() = default;

	Sphere_tpl<double> GetObjectSphere() const
	{
		const SNode_Hot& rRoot = m_arrNodes_Hot[static_cast<uint16_t>(m_hRoot)];
		return Sphere_tpl<double>(Vec3_tpl<double>(rRoot.center_x, rRoot.center_y, rRoot.center_z), rRoot.radius);
	}

	uint64_t GetNodeCount() const
	{
		return m_nodes;
	}

	uint64_t GetObjectCount() const
	{
		return m_objects;
	}

	NodeH GetRoot() const
	{
		return m_hRoot;
	}

	CigPODWeakPtr<CReplicatedEntity> GetHostReplicatedEntity() const
	{
		return m_pHostReplicatedEntity;
	}

	void Insert(
		const cig::phmap_adapter::node_hash_map<EntityId, SStreamingGroupHostData, cig::hash<EntityId>, cig::equal_to<EntityId>, eastl::allocator>& rStreamingGroupsPerHost,
		CigPODWeakPtr<CReplicatedEntity>& pReplicatedEntity,
		Vec3_tpl<double> vPosition,
		double fStreamingGroupRadius,
		uint32_t nStreamedInStateIdx);

	void Update(
		const cig::phmap_adapter::node_hash_map<EntityId, SStreamingGroupHostData, cig::hash<EntityId>, cig::equal_to<EntityId>, eastl::allocator>& rStreamingGroupsPerHost,
		CigPODWeakPtr<CReplicatedEntity>& pReplicatedEntity,
		StarHash oldStarHash,
		Vec3_tpl<double> vPosition,
		double fStreamingGroupRadius);

	bool RemoveFromStreamedInState(
		CigPODWeakPtr<CReplicatedEntity>& pReplicatedEntity,
		CIGThreadSafeObjectContainer<SStreamedInReplicatedEntity>& rStreamedInReplicatedEntities);

	void AddStreamedInState_InsertIntoStarHashTree(
		const cig::phmap_adapter::node_hash_map<EntityId, SStreamingGroupHostData, cig::hash<EntityId>, cig::equal_to<EntityId>, eastl::allocator>& rStreamingGroupsPerHost,
		CigPODWeakPtr<CReplicatedEntity>& pReplicatedEntity,
		CIGThreadSafeObjectContainer<SStreamedInReplicatedEntity>& rStreamedInReplicatedEntities);

	void QueryObjects_Recursive(
		const NodeH hNode,
		const SQuery& rQuery,
		const size_t nDynamicObjectCount,
		const SDynamicObjectEntry* arrDynamicObjects,
		CIGThreadSafeContainer& rDynamicObjectAllocator);

	void UpdateCachedChildStreamingGroupHostData(
		CigPODWeakPtr<CReplicatedEntity>& pReplicatedEntity,
		CIGThreadSafeObjectContainer<SStreamedInReplicatedEntity>& rStreamedInReplicatedEntities,
		SStreamingGroupHostData* pChildStreamingGroupHostData);

	void ClearCachedChildStreamingGroupHostData(
		CigPODWeakPtr<CReplicatedEntity>& pReplicatedEntity,
		CIGThreadSafeObjectContainer<SStreamedInReplicatedEntity>& rStreamedInReplicatedEntities,
		SStreamingGroupHostData* pChildStreamingGroupHostDataToClear);

	void UpdateObjectFlags(CigPODWeakPtr<CReplicatedEntity>& pReplicatedEntity);

	void OnUnstreamableHostBoundsChanged(
		const cig::phmap_adapter::node_hash_map<EntityId, SStreamingGroupHostData, cig::hash<EntityId>, cig::equal_to<EntityId>, eastl::allocator>& rStreamingGroupsPerHost,
		const Sphere_tpl<double>& rOldObjectSphere);

	bool Remove_Recursive(
		NodeH hNode,
		CigPODWeakPtr<CReplicatedEntity>& pReplicatedEntity,
		const StarHash& rStarHash,
		uint32_t* pStreamedInStateIdx);

private:
	friend class CStarHashService;

	void PatchUnstreamableHostBounds(
		const cig::phmap_adapter::node_hash_map<EntityId, SStreamingGroupHostData, cig::hash<EntityId>, cig::equal_to<EntityId>, eastl::allocator>& rStreamingGroupsPerHost,
		CigPODWeakPtr<CReplicatedEntity>& pHostReplicatedEntity,
		Vec3_tpl<double>& rPosition,
		double& rStreamingGroupRadius,
		StarHash* pOldStarHash);

	std::pair<bool, bool> Update_Recursive(
		NodeH hNode,
		CigPODWeakPtr<CReplicatedEntity>& pReplicatedEntity,
		const StarHash& rOldStarHash,
		const Vec3_tpl<double>& rAdjustedPosition,
		double fStreamingGroupRadius,
		const StarHash& rStarHash);

	void FindOrCreateInsertNode_Recursive(
		NodeH* const arrNodeStack,
		size_t& rNodeStackSize,
		NodeH hNode,
		size_t nLevel,
		AABB_tpl<double> rCellBounds,
		const Vec3_tpl<double>& rPosition,
		double fStreamingGroupRadius,
		const StarHash& rStarHash);

	void InsertNewChildNode(
		NodeH* const arrNodeStack,
		size_t& rNodeStackSize,
		NodeH hNode,
		NodeH hNodeToInsert);

	bool ContainsStreamingGroup(
		const AABB_tpl<double>& rBounds,
		const Vec3_tpl<double>& rPos,
		const double fRadius);

	NodeH ComputeNearNode(const NodeH hNode, const StarHash& rStarHash);

	void InsertObjectIntoNode(
		NodeH* const arrNodeStack,
		size_t nNodeStackSize,
		CigPODWeakPtr<CReplicatedEntity>& pReplicatedEntity,
		const Vec3_tpl<double>& rPos,
		const double fStreamingRadius,
		const uint32_t nStreamedInStateIdx,
		const StarHash& rStarHash);

	bool TryToSplitNodeIntoChildren(const NodeH hNode);
	bool RefreshBounds(NodeH hNode);
	void UpdateNodeCullingBounds(NodeH hNode);
	void TryToMergeChildrenIntoNode(NodeH hNode);

	uint32_t AddStreamedInState(
		const SQuery& rQuery,
		SNode_ObjectsHeader::SEntry& rEntry,
		NodeH hNode,
		uint32_t nObjectPos);

	NodeH ComputeAncestorNode(
		const StarHash& rStarHash0,
		const StarHash& rStarHash1,
		size_t nLevel,
		const AABB_tpl<double>& rCellBounds);

	NodeH AllocateNode(
		uint8_t nLevel,
		uint8_t nSpatialIdx,
		const Vec3_tpl<double>& rMin,
		const Vec3_tpl<double>& rMax);

	void ReleaseNode(NodeH hNode);
	void ClearChildNodes(NodeH hNode);
	void InsertChildNode(NodeH hNode, uint8_t nInsertPos, NodeH hChildNode);
	void RemoveChildNode(NodeH hNode, uint8_t nRemovePos, NodeH hChildNode);
	uint32_t GetChildNodeCount(NodeH hNode);
	NodeH* GetChildNodeArray(NodeH hNode);
	void SwapObjects(NodeH hNode, uint32_t nIndex0, uint32_t nIndex1);
	void MoveObjectForDelete(NodeH hNode, const uint32_t nObjectToDeleteIdx, const uint32_t nObjectKeepIdx);

	uint16_t InsertObject(
		NodeH hNode,
		CigPODWeakPtr<CReplicatedEntity>& pReplicatedEntity,
		const Vec3_tpl<double>& rPos,
		const double fStreamingRadius,
		uint32_t nStreamedInStateIdx);

	bool RemoveObject(
		NodeH hNode,
		CigPODWeakPtr<CReplicatedEntity>& pReplicatedEntity,
		uint32_t* pStreamedInStateIdx);

	SNode_ObjectsHeader* ReallocObjectStorage(SNode_ObjectsHeader* pOldHeader, uint32_t nNewCapacity);
	SNode_ObjectsHeader::SEntry* GetObjectStorage(NodeH hNode);
	CigPODWeakPtr<CReplicatedEntity>* GetReplicatedEntitiesArray(NodeH hNode);
	void ValidateObjectStorageOrdering(NodeH hNode) const;
	static uint8_t ComputeChildSpatialIndex(const StarHash& rStarHash, size_t nLevel);

	uint64_t m_nodes = 0;
	uint64_t m_objects = 0;
	NodeH m_hRoot = NodeH::INVALID;
	std::vector<SNode_Cold> m_arrNodes_Cold;
	std::vector<SNode_Hot> m_arrNodes_Hot;
	std::vector<NodeH> m_arrNodeFreeList;
	CigPODWeakPtr<CReplicatedEntity> m_pHostReplicatedEntity;
	cig::phmap_adapter::node_hash_map<EntityId, StarHash, cig::hash<EntityId>, cig::equal_to<EntityId>, eastl::allocator>* m_previousStarHash = nullptr;
};
