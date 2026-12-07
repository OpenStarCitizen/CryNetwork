#include "StdAfx.h"
#include "StarHashTree.h"

#include <algorithm>
#include <cfloat>
#include <cmath>
#include <cstring>
#include <intrin.h>
#include <limits>

#include "CryAssert.h"
#include "NetCVars.h"
#include "Profiling/CigProfile.h"
#include "Replication/ReplicatedEntity.h"
#include "Services/StarHashService.h"

namespace
{
	const double kStarHashCoordinateBias = 1099511627776.0;
	const double kStarHashWorldExtent = 2199023255552.0;
	const double kEmptyBoxMinSentinel = 1.0e150;
	const double kEmptyBoxMaxSentinel = -1.0e150;
	const double kMergeThresholdRatio = 2.0 / 3.0;
	const double kSmallNodeMinSize = 8192.0;
	const uint32_t kEntityFlagInstanced = 0x80000u;

	uint8_t ExtractStarHashLevel(const StarHash& rStarHash)
	{
		const uint64_t highPart = (rStarHash.nValue1 >> 56) & 0xF0ull;
		const uint64_t lowPart = rStarHash.nValue0 >> 60;
		return static_cast<uint8_t>(highPart | lowPart);
	}
}

bool CompareStarHash(const StarHash& rA, const StarHash& rB, const size_t nLevel)
{
	uint8_t shiftHigh = 54;
	for (size_t i = 0; i < 10 && i < nLevel; ++i)
	{
		if ((((rB.nValue1 ^ rA.nValue1) >> shiftHigh) & 0x3Full) != 0)
		{
			return false;
		}
		shiftHigh -= 6;
	}

	uint8_t shiftLow = 54;
	for (size_t j = 10; j < 20 && j < nLevel; ++j)
	{
		if ((((rB.nValue0 ^ rA.nValue0) >> shiftLow) & 0x3Full) != 0)
		{
			return false;
		}
		shiftLow -= 6;
	}

	return true;
}

StarHash CReplicatedEntityStarHashTree::SNode_Cold::GetStarHash() const
{
	const Vec3_tpl<double> center = (cellBounds.min + cellBounds.max) * 0.5 - Vec3_tpl<double>(kStarHashCoordinateBias);
	const double radius = (cellBounds.max.x - cellBounds.min.x) * 0.5;
	StarHash result;
	StarHash::s_pEncodeValue(&center, radius, &result);
	return result;
}

CReplicatedEntityStarHashTree::CReplicatedEntityStarHashTree(
	CigPODWeakPtr<CReplicatedEntity> pHostReplicatedEntity,
	cig::phmap_adapter::node_hash_map<EntityId, StarHash, cig::hash<EntityId>, cig::equal_to<EntityId>, eastl::allocator>* pPreviousStarHash)
	: m_nodes(0)
	, m_objects(0)
	, m_hRoot(NodeH::INVALID)
	, m_pHostReplicatedEntity(pHostReplicatedEntity)
	, m_previousStarHash(pPreviousStarHash)
{
	CRY_ASSERT_MESSAGE(
		!m_pHostReplicatedEntity.IsValid() || m_pHostReplicatedEntity->IsZoneHost() || m_pHostReplicatedEntity->IsUnstreamable(),
		"m_pHostReplicatedEntity == nullptr || m_pHostReplicatedEntity->IsZoneHost() || m_pHostReplicatedEntity->IsUnstreamable()");

	const Vec3_tpl<double> vMin(0.0, 0.0, 0.0);
	const Vec3_tpl<double> vMax(kStarHashWorldExtent, kStarHashWorldExtent, kStarHashWorldExtent);
	m_hRoot = AllocateNode(0, 0, vMin, vMax);
}

uint8_t CReplicatedEntityStarHashTree::ComputeChildSpatialIndex(const StarHash& rStarHash, size_t nLevel)
{
	CRY_ASSERT_MESSAGE(nLevel < StarHash::NUM_LEVELS, "nLevel < StarHash::NUM_LEVELS");
	const uint64_t value = (nLevel < 10) ? rStarHash.nValue1 : rStarHash.nValue0;
	const uint8_t shift = static_cast<uint8_t>(((nLevel < 10) ? 54 : 114) - 6 * static_cast<uint8_t>(nLevel));
	return static_cast<uint8_t>((value >> shift) & 0x3Full);
}

void CReplicatedEntityStarHashTree::ValidateObjectStorageOrdering(NodeH hNode) const
{
	const SNode_Hot& rNodeHot = m_arrNodes_Hot[static_cast<uint16_t>(hNode)];
	const SNode_ObjectsHeader* pHeader = rNodeHot.arrObjects;
	if (pHeader == nullptr || pHeader->nObjectCount == 0)
	{
		return;
	}

	const SNode_ObjectsHeader::SEntry* arrObject = reinterpret_cast<const SNode_ObjectsHeader::SEntry*>(pHeader + 1);
	const uint16_t nDynamicObjectCount = pHeader->nDynamicObjectCount;
	const uint16_t nObjectCount = pHeader->nObjectCount;
	const int nLastDynamicElementIdx = static_cast<int>(nDynamicObjectCount) - 1;
	const bool bNodeOnlyContainsDynamicObjects = (nDynamicObjectCount == nObjectCount);

	CRY_ASSERT_MESSAGE(
		nLastDynamicElementIdx < 0 || arrObject[nLastDynamicElementIdx].bIsDynamicObject == true,
		"nLastDynamicElementIdx < 0 || arrObject[nLastDynamicElementIdx].bIsDynamicObject == true");
	CRY_ASSERT_MESSAGE(
		nLastDynamicElementIdx < 1 || arrObject[nLastDynamicElementIdx - 1].bIsDynamicObject == true,
		"nLastDynamicElementIdx < 1 || arrObject[nLastDynamicElementIdx - 1].bIsDynamicObject == true");
	CRY_ASSERT_MESSAGE(
		bNodeOnlyContainsDynamicObjects || arrObject[nLastDynamicElementIdx + 1].bIsDynamicObject == false,
		"bNodeOnlyContainsDynamicObjects || arrObject[nLastDynamicElementIdx + 1].bIsDynamicObject == false");
	CRY_ASSERT_MESSAGE(
		bNodeOnlyContainsDynamicObjects || arrObject[nObjectCount - 1].bIsDynamicObject == false,
		"bNodeOnlyContainsDynamicObjects || arrObject[nLastElementIdx].bIsDynamicObject == false");
}

void CReplicatedEntityStarHashTree::PatchUnstreamableHostBounds(
	const cig::phmap_adapter::node_hash_map<EntityId, SStreamingGroupHostData, cig::hash<EntityId>, cig::equal_to<EntityId>, eastl::allocator>& rStreamingGroupsPerHost,
	CigPODWeakPtr<CReplicatedEntity>& pHostReplicatedEntity,
	Vec3_tpl<double>& rPosition,
	double& rStreamingGroupRadius,
	StarHash* pOldStarHash)
{
	CRY_ASSERT(pHostReplicatedEntity.IsValid());
	CRY_ASSERT_MESSAGE(pHostReplicatedEntity->IsUnstreamable(), "pHostReplicatedEntity->IsUnstreamable()");

	rPosition = Vec3_tpl<double>(0.0, 0.0, 0.0);
	rStreamingGroupRadius = 0.0;

	if (pOldStarHash != nullptr && m_previousStarHash != nullptr)
	{
		cig::phmap_adapter::node_hash_map<EntityId, StarHash, cig::hash<EntityId>, cig::equal_to<EntityId>, eastl::allocator>::const_iterator itPrev =
			m_previousStarHash->find(pHostReplicatedEntity->GetEntityId());
		if (itPrev != m_previousStarHash->end())
		{
			*pOldStarHash = itPrev->second;
		}
	}

	cig::phmap_adapter::node_hash_map<EntityId, SStreamingGroupHostData, cig::hash<EntityId>, cig::equal_to<EntityId>, eastl::allocator>::const_iterator itHost =
		rStreamingGroupsPerHost.find(pHostReplicatedEntity->GetEntityId());
	if (itHost == rStreamingGroupsPerHost.end())
	{
		rPosition = Vec3_tpl<double>(0.0, 0.0, 0.0);
		rStreamingGroupRadius = 0.0;
	}
	else
	{
		const Sphere_tpl<double> hostSphere = itHost->second.pRadixTree->GetObjectSphere();
		rPosition = hostSphere.center;
		rStreamingGroupRadius = hostSphere.radius;
	}

	if (pHostReplicatedEntity->GetParent().IsValid())
	{
		CRY_ASSERT_MESSAGE(
			pHostReplicatedEntity->GetParent()->IsZoneHost() || pHostReplicatedEntity->GetParent()->IsUnstreamable(),
			"pReplicatedEntity->GetParent() == nullptr || pReplicatedEntity->GetParent()->IsZoneHost() || pReplicatedEntity->GetParent()->IsUnstreamable()");
	}

	rPosition = pHostReplicatedEntity->GetTransform().Get() * rPosition;
	StarHash newStarHash;
	StarHash::s_pEncodeValue(&rPosition, rStreamingGroupRadius, &newStarHash);

	if (m_previousStarHash != nullptr)
	{
		(*m_previousStarHash)[pHostReplicatedEntity->GetEntityId()] = newStarHash;
	}
}

void CReplicatedEntityStarHashTree::OnUnstreamableHostBoundsChanged(
	const cig::phmap_adapter::node_hash_map<EntityId, SStreamingGroupHostData, cig::hash<EntityId>, cig::equal_to<EntityId>, eastl::allocator>& rStreamingGroupsPerHost,
	const Sphere_tpl<double>& rOldObjectSphere)
{
	if (!m_pHostReplicatedEntity.IsValid())
	{
		return;
	}

	if (!m_pHostReplicatedEntity->IsUnstreamable() || m_pHostReplicatedEntity->IsRemoving())
	{
		return;
	}

	const CigPODWeakPtr<CReplicatedEntity> pParentHost = m_pHostReplicatedEntity->GetParent();
	if (!pParentHost.IsValid())
	{
		return;
	}

	cig::phmap_adapter::node_hash_map<EntityId, SStreamingGroupHostData, cig::hash<EntityId>, cig::equal_to<EntityId>, eastl::allocator>::const_iterator itParentHostRadixTree =
		rStreamingGroupsPerHost.find(pParentHost->GetEntityId());
	CRY_ASSERT_MESSAGE(
		itParentHostRadixTree != rStreamingGroupsPerHost.end(),
		"itParentHostRadixTree != rStreamingGroupsPerHost.end()");

	const Vec3_tpl<double> vOldLocalCenter = m_pHostReplicatedEntity->GetTransform().Get().GetInverted() * rOldObjectSphere.center;
	StarHash oldStarHash;
	StarHash::s_pEncodeValue(&vOldLocalCenter, rOldObjectSphere.radius, &oldStarHash);

	CigPODWeakPtr<CReplicatedEntity> pHostEntity = m_pHostReplicatedEntity;
	itParentHostRadixTree->second.pRadixTree->Update(
		rStreamingGroupsPerHost,
		pHostEntity,
		oldStarHash,
		Vec3_tpl<double>(0.0, 0.0, 0.0),
		0.0);
}

void CReplicatedEntityStarHashTree::Insert(
	const cig::phmap_adapter::node_hash_map<EntityId, SStreamingGroupHostData, cig::hash<EntityId>, cig::equal_to<EntityId>, eastl::allocator>& rStreamingGroupsPerHost,
	CigPODWeakPtr<CReplicatedEntity>& pReplicatedEntity,
	Vec3_tpl<double> vPosition,
	double fStreamingGroupRadius,
	uint32_t nStreamedInStateIdx)
{
	CRY_ASSERT(pReplicatedEntity.IsValid());

	if (pReplicatedEntity->IsUnstreamable())
	{
		PatchUnstreamableHostBounds(rStreamingGroupsPerHost, pReplicatedEntity, vPosition, fStreamingGroupRadius, nullptr);
	}

	const Sphere_tpl<double> oldObjectSphere = GetObjectSphere();

	StarHash rStarHash;
	StarHash::s_pEncodeValue(&vPosition, fStreamingGroupRadius, &rStarHash);

	const Vec3_tpl<double> vAdjustedPos = vPosition + Vec3_tpl<double>(kStarHashCoordinateBias);

	NodeH arrNodeStack[StarHash::NUM_LEVELS]{};
	size_t nNodeStackSize = 0;
	const AABB_tpl<double> rootBounds = m_arrNodes_Cold[static_cast<uint16_t>(m_hRoot)].cellBounds;

	FindOrCreateInsertNode_Recursive(
		arrNodeStack,
		nNodeStackSize,
		m_hRoot,
		0,
		rootBounds,
		vAdjustedPos,
		fStreamingGroupRadius,
		rStarHash);

	InsertObjectIntoNode(
		arrNodeStack,
		nNodeStackSize,
		pReplicatedEntity,
		vPosition,
		fStreamingGroupRadius,
		nStreamedInStateIdx,
		rStarHash);

	const Sphere_tpl<double> newObjectSphere = GetObjectSphere();
	if (newObjectSphere.center.x != oldObjectSphere.center.x
		|| newObjectSphere.center.y != oldObjectSphere.center.y
		|| newObjectSphere.center.z != oldObjectSphere.center.z
		|| newObjectSphere.radius != oldObjectSphere.radius)
	{
		OnUnstreamableHostBoundsChanged(rStreamingGroupsPerHost, oldObjectSphere);
	}
}

void CReplicatedEntityStarHashTree::Update(
	const cig::phmap_adapter::node_hash_map<EntityId, SStreamingGroupHostData, cig::hash<EntityId>, cig::equal_to<EntityId>, eastl::allocator>& rStreamingGroupsPerHost,
	CigPODWeakPtr<CReplicatedEntity>& pReplicatedEntity,
	StarHash oldStarHash,
	Vec3_tpl<double> vPosition,
	double fStreamingGroupRadius)
{
	CRY_ASSERT(pReplicatedEntity.IsValid());

	if (pReplicatedEntity->IsUnstreamable())
	{
		PatchUnstreamableHostBounds(rStreamingGroupsPerHost, pReplicatedEntity, vPosition, fStreamingGroupRadius, &oldStarHash);
	}

	const Sphere_tpl<double> oldObjectSphere = GetObjectSphere();

	StarHash rStarHash;
	StarHash::s_pEncodeValue(&vPosition, fStreamingGroupRadius, &rStarHash);

	const Vec3_tpl<double> vAdjustedPos = vPosition + Vec3_tpl<double>(kStarHashCoordinateBias);

	const std::pair<bool, bool> updateRes = Update_Recursive(
		m_hRoot,
		pReplicatedEntity,
		oldStarHash,
		vAdjustedPos,
		fStreamingGroupRadius,
		rStarHash);

	if (!updateRes.first)
	{
		uint32_t nStreamedInStateIdx = ~0u;
		Remove_Recursive(m_hRoot, pReplicatedEntity, oldStarHash, &nStreamedInStateIdx);

		NodeH arrNodeStack[StarHash::NUM_LEVELS]{};
		size_t nNodeStackSize = 0;
		const AABB_tpl<double> rootBounds = m_arrNodes_Cold[static_cast<uint16_t>(m_hRoot)].cellBounds;

		FindOrCreateInsertNode_Recursive(
			arrNodeStack,
			nNodeStackSize,
			m_hRoot,
			0,
			rootBounds,
			vAdjustedPos,
			fStreamingGroupRadius,
			rStarHash);

		InsertObjectIntoNode(
			arrNodeStack,
			nNodeStackSize,
			pReplicatedEntity,
			vPosition,
			fStreamingGroupRadius,
			nStreamedInStateIdx,
			rStarHash);
	}

	const Sphere_tpl<double> newObjectSphere = GetObjectSphere();
	if (newObjectSphere.center.x != oldObjectSphere.center.x
		|| newObjectSphere.center.y != oldObjectSphere.center.y
		|| newObjectSphere.center.z != oldObjectSphere.center.z
		|| newObjectSphere.radius != oldObjectSphere.radius)
	{
		OnUnstreamableHostBoundsChanged(rStreamingGroupsPerHost, oldObjectSphere);
	}
}

std::pair<bool, bool> CReplicatedEntityStarHashTree::Update_Recursive(
	NodeH hNode,
	CigPODWeakPtr<CReplicatedEntity>& pReplicatedEntity,
	const StarHash& rOldStarHash,
	const Vec3_tpl<double>& rAdjustedPosition,
	double fStreamingGroupRadius,
	const StarHash& rStarHash)
{
	CRY_ASSERT(pReplicatedEntity.IsValid());

	const uint16_t nNodeIdx = static_cast<uint16_t>(hNode);
	SNode_Cold& rNodeCold = m_arrNodes_Cold[nNodeIdx];
	SNode_Hot& rNodeHot = m_arrNodes_Hot[nNodeIdx];

	const CStarHashServiceHandle handle = pReplicatedEntity->GetStarHashServiceHandle();
	const NodeH hObjNode = static_cast<NodeH>(handle.hNode);
	const uint16_t nObjectIdx = handle.nObjectPos;

	if (hNode == hObjNode)
	{
		if (rNodeCold.nLevel >= NEAR_NODE_LEVEL && ExtractStarHashLevel(rStarHash) >= NEAR_NODE_LEVEL)
		{
			if (!ContainsStreamingGroup(rNodeCold.cellBounds, rAdjustedPosition, fStreamingGroupRadius))
			{
				return std::make_pair(false, false);
			}
		}
		else
		{
			const Vec3_tpl<double> vWorldPos = rAdjustedPosition - Vec3_tpl<double>(kStarHashCoordinateBias);
			if ((fStreamingGroupRadius * fStreamingGroupRadius) < vWorldPos.GetLengthSquared())
			{
				return std::make_pair(false, false);
			}
		}

		CRY_ASSERT_MESSAGE(rNodeHot.arrObjects != nullptr, "rNode_Hot.arrObjects != nullptr");
		CRY_ASSERT_MESSAGE(nObjectIdx < rNodeHot.arrObjects->nObjectCount, "nObjectIdx < rNode_Hot.arrObjects->nObjectCount");

		CigPODWeakPtr<CReplicatedEntity>* arrReplicatedEntities = GetReplicatedEntitiesArray(hNode);
		CRY_ASSERT_MESSAGE(arrReplicatedEntities[nObjectIdx] == pReplicatedEntity, "arrReplicatedEntities[nObjectIdx] == pReplicatedEntity");

		SNode_ObjectsHeader::SEntry* arrEntries = GetObjectStorage(hNode);
		SNode_ObjectsHeader::SEntry& rEntry = arrEntries[nObjectIdx];

		const Vec3_tpl<double> vLocalPos = rAdjustedPosition - Vec3_tpl<double>(kStarHashCoordinateBias);
		rEntry.x = vLocalPos.x;
		rEntry.y = vLocalPos.y;
		rEntry.z = vLocalPos.z;
		rEntry.radius = fStreamingGroupRadius;
		rEntry.nEntityFlags = static_cast<uint32_t>(pReplicatedEntity->GetFlags());

		CRY_ASSERT_MESSAGE(
			CompareStarHash(rNodeCold.GetStarHash(), rStarHash, rNodeCold.nLevel) == true,
			"CompareStarHash(rNode_Cold.GetStarHash(), rStarHash, rNode_Cold.nLevel) == true");
		CRY_ASSERT_MESSAGE(
			rEntry.nEntityId == pReplicatedEntity->GetEntityId(),
			"rEntry.nEntityId == pReplicatedEntity->GetEntityId()");

		const Vec3_tpl<double> vObjMin = rAdjustedPosition - Vec3_tpl<double>(fStreamingGroupRadius);
		const Vec3_tpl<double> vObjMax = rAdjustedPosition + Vec3_tpl<double>(fStreamingGroupRadius);

		bool bBoundsChanged = false;
		bool bNeedsRefresh = false;

		for (int axis = 0; axis < 3; ++axis)
		{
			if (vObjMin[axis] < rNodeCold.objectBounds.min[axis])
			{
				bBoundsChanged = true;
				rNodeCold.objectBounds.min[axis] = vObjMin[axis];
				rNodeCold.arrAxisDefiningObjects[axis] = nObjectIdx;
			}
			if (vObjMax[axis] > rNodeCold.objectBounds.max[axis])
			{
				bBoundsChanged = true;
				rNodeCold.objectBounds.max[axis] = vObjMax[axis];
				rNodeCold.arrAxisDefiningObjects[axis + 3] = nObjectIdx;
			}
			if ((rNodeCold.arrAxisDefiningObjects[axis] == nObjectIdx && vObjMin[axis] > rNodeCold.objectBounds.min[axis])
				|| (rNodeCold.arrAxisDefiningObjects[axis + 3] == nObjectIdx && vObjMax[axis] < rNodeCold.objectBounds.max[axis]))
			{
				bNeedsRefresh = true;
				break;
			}
		}

		if (bNeedsRefresh)
		{
			bBoundsChanged = bBoundsChanged || RefreshBounds(hNode);
		}

		if (bBoundsChanged)
		{
			UpdateNodeCullingBounds(hNode);
		}

		return std::make_pair(true, bBoundsChanged);
	}

	const uint8_t nChildSpatialIdx = ComputeChildSpatialIndex(rOldStarHash, rNodeCold.nLevel);
	const uint64_t nChildMask = 1ull << nChildSpatialIdx;
	CRY_ASSERT_MESSAGE((rNodeCold.nChildMask & nChildMask) != 0, "(rNode_Cold.nChildMask & nChildMask) != 0");

	const uint16_t nChildArrayIdx = static_cast<uint16_t>(__popcnt64((nChildMask - 1ull) & rNodeCold.nChildMask));
	const NodeH hChildNode = GetChildNodeArray(hNode)[nChildArrayIdx];

	const std::pair<bool, bool> childResult = Update_Recursive(
		hChildNode,
		pReplicatedEntity,
		rOldStarHash,
		rAdjustedPosition,
		fStreamingGroupRadius,
		rStarHash);

	const SNode_Cold& rChildCold = m_arrNodes_Cold[static_cast<uint16_t>(hChildNode)];
	CRY_ASSERT_MESSAGE(
		rNodeCold.cellBounds.ContainsBox(rChildCold.objectBounds),
		"rNode_Cold.cellBounds.ContainsBox(m_arrNodes_Cold[hChildNode].objectBounds)");

	bool bBoundsChanged = false;
	if (childResult.second)
	{
		const uint16_t nAxisMarker = static_cast<uint16_t>(nChildArrayIdx | SNode_Cold::AXIS_DEFINING_NODE_MARKER);
		bool bNeedsRefresh = false;

		for (int axis = 0; axis < 3; ++axis)
		{
			if (rChildCold.objectBounds.min[axis] < rNodeCold.objectBounds.min[axis])
			{
				bBoundsChanged = true;
				rNodeCold.objectBounds.min[axis] = rChildCold.objectBounds.min[axis];
				rNodeCold.arrAxisDefiningObjects[axis] = nAxisMarker;
			}
			if (rChildCold.objectBounds.max[axis] > rNodeCold.objectBounds.max[axis])
			{
				bBoundsChanged = true;
				rNodeCold.objectBounds.max[axis] = rChildCold.objectBounds.max[axis];
				rNodeCold.arrAxisDefiningObjects[axis + 3] = nAxisMarker;
			}
			if ((rNodeCold.arrAxisDefiningObjects[axis] == nAxisMarker && rChildCold.objectBounds.min[axis] > rNodeCold.objectBounds.min[axis])
				|| (rNodeCold.arrAxisDefiningObjects[axis + 3] == nAxisMarker && rChildCold.objectBounds.max[axis] < rNodeCold.objectBounds.max[axis]))
			{
				bNeedsRefresh = true;
				break;
			}
		}

		if (bNeedsRefresh)
		{
			bBoundsChanged = bBoundsChanged || RefreshBounds(hNode);
		}

		if (bBoundsChanged)
		{
			UpdateNodeCullingBounds(hNode);
		}
	}

	return std::make_pair(childResult.first, bBoundsChanged);
}

void CReplicatedEntityStarHashTree::UpdateObjectFlags(CigPODWeakPtr<CReplicatedEntity>& pReplicatedEntity)
{
	CRY_ASSERT(pReplicatedEntity.IsValid());
	const CStarHashServiceHandle handle = pReplicatedEntity->GetStarHashServiceHandle();
	const NodeH hNode = static_cast<NodeH>(handle.hNode);
	const uint16_t nObjectIdx = handle.nObjectPos;
	const SNode_Hot& rNodeHot = m_arrNodes_Hot[static_cast<uint16_t>(hNode)];
	CRY_ASSERT_MESSAGE(rNodeHot.arrObjects->nObjectCount > 0, "rNode_Hot.arrObjects->nObjectCount > 0");
	CRY_ASSERT_MESSAGE(rNodeHot.arrObjects->nObjectCount > nObjectIdx, "rNode_Hot.arrObjects->nObjectCount > nObjectIdx");
	SNode_ObjectsHeader::SEntry& rEntry = GetObjectStorage(hNode)[nObjectIdx];
	CRY_ASSERT_MESSAGE(rEntry.nEntityId == pReplicatedEntity->GetEntityId(), "rEntry.nEntityId == pReplicatedEntity->GetEntityId()");
	rEntry.nEntityFlags = static_cast<uint32_t>(pReplicatedEntity->GetFlags());
}

bool CReplicatedEntityStarHashTree::RemoveFromStreamedInState(
	CigPODWeakPtr<CReplicatedEntity>& pReplicatedEntity,
	CIGThreadSafeObjectContainer<SStreamedInReplicatedEntity>& rStreamedInReplicatedEntities)
{
	CRY_ASSERT(pReplicatedEntity.IsValid());
	const CStarHashServiceHandle handle = pReplicatedEntity->GetStarHashServiceHandle();
	if (handle == CStarHashServiceHandle::INVALID)
	{
		return false;
	}

	const NodeH hNodeToReplace = static_cast<NodeH>(handle.hNode);
	const uint16_t nObjectPosToReplace = handle.nObjectPos;
	const SNode_ObjectsHeader* pHeaderToReplace = m_arrNodes_Hot[static_cast<uint16_t>(hNodeToReplace)].arrObjects;
	CRY_ASSERT_MESSAGE(nObjectPosToReplace < pHeaderToReplace->nObjectCount, "nObjectPosToReplace < pHeaderToReplace->nObjectCount");
	CRY_ASSERT_MESSAGE(GetReplicatedEntitiesArray(hNodeToReplace)[nObjectPosToReplace] == pReplicatedEntity, "GetReplicatedEntitiesArray(hNodeToReplace)[nObjectPosToReplace] == pReplicatedEntity");

	SNode_ObjectsHeader::SEntry* arrEntriesToReplace = GetObjectStorage(hNodeToReplace);
	const uint32_t nStreamedInStateIdxToReplace = arrEntriesToReplace[nObjectPosToReplace].nStreamedInStateIdx;
	if (nStreamedInStateIdxToReplace == ~0u)
	{
		return false;
	}

	SStreamedInReplicatedEntity& rStateToRemove = rStreamedInReplicatedEntities[nStreamedInStateIdxToReplace];
	if (rStateToRemove.pChildStreamingGroupHostData != nullptr)
	{
		SStreamingGroupHostData* pChildData = rStateToRemove.pChildStreamingGroupHostData;
		if (pChildData->nRefCount_ChildStreamingGroupHostData != 1)
		{
			const CigPODWeakPtr<CReplicatedEntity> pCurrentHost = pReplicatedEntity->GetParent();
			const CigPODWeakPtr<CReplicatedEntity> pOldHost = pChildData->pHostReplicatedEntity_DebugOnly;
			CRY_ASSERT_MESSAGE(
				false,
				"The current entity is being referenced more than once by its host(s). refCount=%u, entityId=%llu, entityName=%s, entityClass=%s, currentHostId=%llucurrentHostName=%s, currentHostClass=%s oldHostId=%lluoldHostName=%s, oldHostClass=%s",
				pChildData->nRefCount_ChildStreamingGroupHostData,
				pReplicatedEntity->GetEntityId().GetValue(),
				pReplicatedEntity->GetName(),
				pReplicatedEntity->GetClassName(),
				pCurrentHost.IsValid() ? pCurrentHost->GetEntityId().GetValue() : 0ull,
				pCurrentHost.IsValid() ? pCurrentHost->GetName() : "Unknown",
				pCurrentHost.IsValid() ? pCurrentHost->GetClassName() : "Unknown",
				pOldHost.IsValid() ? pOldHost->GetEntityId().GetValue() : 0ull,
				pOldHost.IsValid() ? pOldHost->GetName() : "Unknown",
				pOldHost.IsValid() ? pOldHost->GetClassName() : "Unknown");
		}
		--pChildData->nRefCount_ChildStreamingGroupHostData;
		pChildData->pHostReplicatedEntity_DebugOnly.Reset();
		rStateToRemove.pChildStreamingGroupHostData = nullptr;
	}

	const size_t nStreamedInStateSize = rStreamedInReplicatedEntities.Size();
	if (nStreamedInStateIdxToReplace != nStreamedInStateSize - 1)
	{
		rStreamedInReplicatedEntities[nStreamedInStateIdxToReplace] = rStreamedInReplicatedEntities[nStreamedInStateSize - 1];
		const CigPODWeakPtr<CReplicatedEntity> pMovedEntity = rStreamedInReplicatedEntities[nStreamedInStateIdxToReplace].pReplicatedEntity;
		const CStarHashServiceHandle hHandleToMove = pMovedEntity->GetStarHashServiceHandle();
		CRY_ASSERT_MESSAGE(hHandleToMove != CStarHashServiceHandle::INVALID, "hHandleToMove != CStarHashServiceHandle::INVALID");
		const NodeH hNodeToMove = static_cast<NodeH>(hHandleToMove.hNode);
		const uint16_t nObjectPosToMove = hHandleToMove.nObjectPos;
		const SNode_ObjectsHeader* pHeaderToMove = m_arrNodes_Hot[static_cast<uint16_t>(hNodeToMove)].arrObjects;
		CRY_ASSERT_MESSAGE(nObjectPosToMove < pHeaderToMove->nObjectCount, "nObjectPosToMove < pHeaderToMove->nObjectCount");
		CRY_ASSERT_MESSAGE(
			GetReplicatedEntitiesArray(hNodeToMove)[nObjectPosToMove] == pMovedEntity,
			"GetReplicatedEntitiesArray(hNodeToMove)[nObjectPosToMove] == rStreamedInReplicatedEntities[nStreamedInStateIdxToReplace].pReplicatedEntity");
		SNode_ObjectsHeader::SEntry& rMovedEntry = GetObjectStorage(hNodeToMove)[nObjectPosToMove];
		CRY_ASSERT_MESSAGE(
			rMovedEntry.nStreamedInStateIdx == static_cast<uint32_t>(nStreamedInStateSize - 1),
			"GetObjectStorage(hNodeToMove)[nObjectPosToMove].nStreamedInStateIdx == (nStreamedInStateSize - 1)");
		rMovedEntry.nStreamedInStateIdx = nStreamedInStateIdxToReplace;
	}

	arrEntriesToReplace[nObjectPosToReplace].nStreamedInStateIdx = ~0u;
	rStreamedInReplicatedEntities.PopBack();
	return true;
}

void CReplicatedEntityStarHashTree::AddStreamedInState_InsertIntoStarHashTree(
	const cig::phmap_adapter::node_hash_map<EntityId, SStreamingGroupHostData, cig::hash<EntityId>, cig::equal_to<EntityId>, eastl::allocator>& rStreamingGroupsPerHost,
	CigPODWeakPtr<CReplicatedEntity>& pReplicatedEntity,
	CIGThreadSafeObjectContainer<SStreamedInReplicatedEntity>& rStreamedInReplicatedEntities)
{
	CRY_ASSERT(pReplicatedEntity.IsValid());
	CRY_ASSERT_MESSAGE(pReplicatedEntity->IsBoundToAnyView(), "pReplicatedEntity->IsBoundToAnyView()");

	const CStarHashServiceHandle hHandle = pReplicatedEntity->GetStarHashServiceHandle();
	CRY_ASSERT_MESSAGE(hHandle != CStarHashServiceHandle::INVALID, "hHandle != CStarHashServiceHandle::INVALID");

	const NodeH hNode = static_cast<NodeH>(hHandle.hNode);
	const uint16_t nObjectPos = hHandle.nObjectPos;
	const SNode_ObjectsHeader* pHeader = m_arrNodes_Hot[static_cast<uint16_t>(hNode)].arrObjects;
	CRY_ASSERT_MESSAGE(nObjectPos < pHeader->nObjectCount, "nObjectPos < pHeader->nObjectCount");
	CRY_ASSERT_MESSAGE(
		GetReplicatedEntitiesArray(hNode)[nObjectPos] == pReplicatedEntity,
		"GetReplicatedEntitiesArray(hNode)[nObjectPos] == pReplicatedEntity");

	SNode_ObjectsHeader::SEntry* arrEntries = GetObjectStorage(hNode);
	CRY_ASSERT_MESSAGE(arrEntries[nObjectPos].nStreamedInStateIdx == ~0u, "nOldStreamedInStateIdx == ~0");

	SStreamedInReplicatedEntity newState;
	newState.pReplicatedEntity = pReplicatedEntity;
	newState.accumulateBoundViews = pReplicatedEntity->GetBoundViews();
	newState.bIsStreamedIn = true;
	newState.bIsStreamingGroupHost = pReplicatedEntity->IsZoneHost() || pReplicatedEntity->IsUnstreamable();
	newState.bIsUnstreamable = pReplicatedEntity->IsUnstreamable();
	newState.pChildStreamingGroupHostData = nullptr;

	if (newState.bIsStreamingGroupHost)
	{
		cig::phmap_adapter::node_hash_map<EntityId, SStreamingGroupHostData, cig::hash<EntityId>, cig::equal_to<EntityId>, eastl::allocator>::const_iterator it =
			rStreamingGroupsPerHost.find(pReplicatedEntity->GetEntityId());
		if (it != rStreamingGroupsPerHost.end())
		{
			SStreamingGroupHostData& rChildHostData = const_cast<SStreamingGroupHostData&>(it->second);
			if (rChildHostData.nRefCount_ChildStreamingGroupHostData != 0)
			{
				const CigPODWeakPtr<CReplicatedEntity> pCurrentHost = pReplicatedEntity->GetParent();
				const CigPODWeakPtr<CReplicatedEntity> pOldHost = rChildHostData.pHostReplicatedEntity_DebugOnly;
				CRY_ASSERT_MESSAGE(
					false,
					"The current entity is already referenced as a child of another host. refCount=%u, entityId=%llu, entityName=%s, entityClass=%s, currentHostId=%llucurrentHostName=%s, currentHostClass=%s oldHostId=%lluoldHostName=%s, oldHostClass=%s",
					rChildHostData.nRefCount_ChildStreamingGroupHostData,
					pReplicatedEntity->GetEntityId().GetValue(),
					pReplicatedEntity->GetName(),
					pReplicatedEntity->GetClassName(),
					pCurrentHost.IsValid() ? pCurrentHost->GetEntityId().GetValue() : 0ull,
					pCurrentHost.IsValid() ? pCurrentHost->GetName() : "Unknown",
					pCurrentHost.IsValid() ? pCurrentHost->GetClassName() : "Unknown",
					pOldHost.IsValid() ? pOldHost->GetEntityId().GetValue() : 0ull,
					pOldHost.IsValid() ? pOldHost->GetName() : "Unknown",
					pOldHost.IsValid() ? pOldHost->GetClassName() : "Unknown");
			}
			++rChildHostData.nRefCount_ChildStreamingGroupHostData;
			rChildHostData.pHostReplicatedEntity_DebugOnly = pReplicatedEntity->GetParent();
			newState.pChildStreamingGroupHostData = &rChildHostData;
		}
	}

	const uint32_t nNewStreamedInStateIdx = static_cast<uint32_t>(rStreamedInReplicatedEntities.Size());
	rStreamedInReplicatedEntities.PushBack(newState);
	arrEntries[nObjectPos].nStreamedInStateIdx = nNewStreamedInStateIdx;
}

void CReplicatedEntityStarHashTree::FindOrCreateInsertNode_Recursive(
	NodeH* const arrNodeStack,
	size_t& rNodeStackSize,
	NodeH hNode,
	size_t nLevel,
	AABB_tpl<double> rCellBounds,
	const Vec3_tpl<double>& rPosition,
	double fStreamingGroupRadius,
	const StarHash& rStarHash)
{
	CRY_ASSERT_MESSAGE(rNodeStackSize < StarHash::NUM_LEVELS, "rNodeStackSize < StarHash::NUM_LEVELS");

	if (rNodeStackSize == 0 || arrNodeStack[rNodeStackSize - 1] != hNode)
	{
		arrNodeStack[rNodeStackSize++] = hNode;
	}

	const uint8_t nChildSpatialIdx = ComputeChildSpatialIndex(rStarHash, nLevel);
	const uint64_t nChildMask = 1ull << nChildSpatialIdx;

	const double dHalfSize = (rCellBounds.max.x - rCellBounds.min.x) * 0.5;
	const double dQuarterSize = dHalfSize * 0.5;

	Vec3_tpl<double> vChildMin;
	vChildMin.x = rCellBounds.min.x + static_cast<double>((nChildSpatialIdx >> 3) & 1u) * dHalfSize + static_cast<double>(nChildSpatialIdx & 1u) * dQuarterSize;
	vChildMin.y = rCellBounds.min.y + static_cast<double>((nChildSpatialIdx >> 4) & 1u) * dHalfSize + static_cast<double>((nChildSpatialIdx >> 1) & 1u) * dQuarterSize;
	vChildMin.z = rCellBounds.min.z + static_cast<double>((nChildSpatialIdx >> 5) & 1u) * dHalfSize + static_cast<double>((nChildSpatialIdx >> 2) & 1u) * dQuarterSize;
	const Vec3_tpl<double> vChildMax = vChildMin + Vec3_tpl<double>(dQuarterSize, dQuarterSize, dQuarterSize);
	const AABB_tpl<double> childBounds(vChildMin, vChildMax);

	const SNode_Cold& rNodeCold = m_arrNodes_Cold[static_cast<uint16_t>(hNode)];
	if (rNodeCold.nLevel > nLevel
		&& !(childBounds.min.x <= rNodeCold.cellBounds.min.x
			&& childBounds.min.y <= rNodeCold.cellBounds.min.y
			&& childBounds.min.z <= rNodeCold.cellBounds.min.z
			&& childBounds.max.x >= rNodeCold.cellBounds.max.x
			&& childBounds.max.y >= rNodeCold.cellBounds.max.y
			&& childBounds.max.z >= rNodeCold.cellBounds.max.z))
	{
		CRY_ASSERT_MESSAGE(nLevel < NEAR_NODE_LEVEL, "nLevel < NEAR_NODE_LEVEL");
		CRY_ASSERT_MESSAGE(rNodeStackSize > 1, "rNodeStackSize > 1");
		--rNodeStackSize;
		const NodeH hParentNode = arrNodeStack[rNodeStackSize - 1];
		const NodeH hNewNode = ComputeNearNode(hParentNode, rStarHash);
		if (!ContainsStreamingGroup(m_arrNodes_Cold[static_cast<uint16_t>(hNewNode)].cellBounds, rPosition, fStreamingGroupRadius))
		{
			ReleaseNode(hNewNode);
			rNodeStackSize = 1;
			arrNodeStack[0] = m_hRoot;
			return;
		}
		InsertNewChildNode(arrNodeStack, rNodeStackSize, hParentNode, hNewNode);
		return;
	}

	const uint8_t nObjectStarHashLevel = ExtractStarHashLevel(rStarHash);
	if (nLevel != nObjectStarHashLevel && ContainsStreamingGroup(childBounds, rPosition, fStreamingGroupRadius))
	{
		const bool bHasMatchingChild = (rNodeCold.nLevel == nLevel) && ((rNodeCold.nChildMask & nChildMask) != 0);
		NodeH hNextNode = hNode;
		if (bHasMatchingChild)
		{
			const uint16_t nChildArrayIdx = static_cast<uint16_t>(__popcnt64((nChildMask - 1ull) & rNodeCold.nChildMask));
			hNextNode = GetChildNodeArray(hNode)[nChildArrayIdx];
		}

		FindOrCreateInsertNode_Recursive(
			arrNodeStack,
			rNodeStackSize,
			hNextNode,
			nLevel + 1,
			childBounds,
			rPosition,
			fStreamingGroupRadius,
			rStarHash);
		return;
	}

	if (nLevel >= NEAR_NODE_LEVEL)
	{
		rNodeStackSize = 1;
		arrNodeStack[0] = m_hRoot;
		return;
	}

	if (rNodeCold.nLevel == nLevel || rNodeCold.nLevel >= NEAR_NODE_LEVEL)
	{
		CRY_ASSERT_MESSAGE(
			CompareStarHash(rNodeCold.GetStarHash(), rStarHash, rNodeCold.nLevel) == true,
			"CompareStarHash(m_arrNodes_Cold[hNode].GetStarHash(), rStarHash, nCurrentNodeLevel) == true");
		return;
	}

	const NodeH hNodeToInsert = ComputeNearNode(hNode, rStarHash);
	CRY_ASSERT_MESSAGE(
		CompareStarHash(m_arrNodes_Cold[static_cast<uint16_t>(hNodeToInsert)].GetStarHash(), rStarHash, m_arrNodes_Cold[static_cast<uint16_t>(hNodeToInsert)].nLevel) == true,
		"CompareStarHash(m_arrNodes_Cold[hNodeToInsert].GetStarHash(), rStarHash, m_arrNodes_Cold[hNodeToInsert].nLevel) == true");
	InsertNewChildNode(arrNodeStack, rNodeStackSize, hNode, hNodeToInsert);
}

void CReplicatedEntityStarHashTree::InsertNewChildNode(
	NodeH* const arrNodeStack,
	size_t& rNodeStackSize,
	NodeH hNode,
	NodeH hNodeToInsert)
{
	SNode_Cold& rNodeCold = m_arrNodes_Cold[static_cast<uint16_t>(hNode)];
	SNode_Cold& rInsertCold = m_arrNodes_Cold[static_cast<uint16_t>(hNodeToInsert)];
	const size_t nNodeLevel = rNodeCold.nLevel;

	if (nNodeLevel == static_cast<size_t>(rInsertCold.nLevel) - 1)
	{
		const StarHash insertStarHash = rInsertCold.GetStarHash();
		const uint8_t nSpatialIdx = ComputeChildSpatialIndex(insertStarHash, nNodeLevel);
		const uint64_t nChildMask = 1ull << nSpatialIdx;
		const uint8_t nInsertPos = static_cast<uint8_t>(__popcnt64((nChildMask - 1ull) & rNodeCold.nChildMask));
		CRY_ASSERT_MESSAGE((rNodeCold.nChildMask & nChildMask) == 0, "(m_arrNodes_Cold[hNode].nChildMask & nChildMask) == 0");

		rInsertCold.nSpatialIdx = nSpatialIdx;
		rNodeCold.nChildMask |= nChildMask;
		InsertChildNode(hNode, nInsertPos, hNodeToInsert);
		arrNodeStack[rNodeStackSize++] = hNodeToInsert;
		return;
	}

	if (GetChildNodeCount(hNode) == 0)
	{
		CRY_ASSERT_MESSAGE(nNodeLevel == 0, "nNodeLevel == 0");
		const StarHash insertStarHash = rInsertCold.GetStarHash();
		const uint8_t nSpatialIdx = ComputeChildSpatialIndex(insertStarHash, nNodeLevel);
		rInsertCold.nSpatialIdx = nSpatialIdx;
		rNodeCold.nChildMask |= (1ull << nSpatialIdx);
		InsertChildNode(hNode, 0, hNodeToInsert);
		arrNodeStack[rNodeStackSize++] = hNodeToInsert;
		return;
	}

	const StarHash nodeToInsertStarHash = rInsertCold.GetStarHash();
	const uint8_t nSpatialIdx = ComputeChildSpatialIndex(nodeToInsertStarHash, nNodeLevel);
	const uint64_t nChildMask = 1ull << nSpatialIdx;
	const uint8_t nExistingChildIdx = static_cast<uint8_t>(__popcnt64((nChildMask - 1ull) & rNodeCold.nChildMask));

	if ((rNodeCold.nChildMask & nChildMask) == 0)
	{
		CRY_ASSERT_MESSAGE(
			CompareStarHash(rNodeCold.GetStarHash(), nodeToInsertStarHash, nNodeLevel) == true,
			"CompareStarHash(m_arrNodes_Cold[hNode].GetStarHash(), m_arrNodes_Cold[hNodeToInsert].GetStarHash(), nNodeLevel) == true");
		rNodeCold.nChildMask |= nChildMask;
		rInsertCold.nSpatialIdx = nSpatialIdx;
		InsertChildNode(hNode, nExistingChildIdx, hNodeToInsert);
		arrNodeStack[rNodeStackSize++] = hNodeToInsert;
		return;
	}

	NodeH* const arrChildNodes = GetChildNodeArray(hNode);
	const NodeH hChildToSplit = arrChildNodes[nExistingChildIdx];
	const StarHash splitNodeStarHash = m_arrNodes_Cold[static_cast<uint16_t>(hChildToSplit)].GetStarHash();
	const NodeH hAncestorNode = ComputeAncestorNode(splitNodeStarHash, nodeToInsertStarHash, nNodeLevel, rNodeCold.cellBounds);

	SNode_Cold& rAncestorCold = m_arrNodes_Cold[static_cast<uint16_t>(hAncestorNode)];
	const StarHash ancestorStarHash = rAncestorCold.GetStarHash();
	const uint8_t nAncestorNodeLevel = rAncestorCold.nLevel;

	CRY_ASSERT_MESSAGE(nAncestorNodeLevel > nNodeLevel, "nAncestorNodeLevel > nNodeLevel");
	CRY_ASSERT_MESSAGE(
		CompareStarHash(rNodeCold.GetStarHash(), ancestorStarHash, nNodeLevel) == true,
		"CompareStarHash(m_arrNodes_Cold[hNode].GetStarHash(), ancestorStarHash, nNodeLevel) == true");
	CRY_ASSERT_MESSAGE(
		CompareStarHash(nodeToInsertStarHash, ancestorStarHash, nAncestorNodeLevel) == true,
		"CompareStarHash(nodeToInsertStarHash, ancestorStarHash, nAncestorNodeLevel) == true");
	CRY_ASSERT_MESSAGE(
		CompareStarHash(splitNodeStarHash, ancestorStarHash, nAncestorNodeLevel) == true,
		"CompareStarHash(splitNodeStarHash, ancestorStarHash, nAncestorNodeLevel) == true");

	const uint8_t nInsertChildSpatialIdx = ComputeChildSpatialIndex(nodeToInsertStarHash, nAncestorNodeLevel);
	const uint8_t nSplitChildSpatialIdx = ComputeChildSpatialIndex(splitNodeStarHash, nAncestorNodeLevel);
	const uint8_t nAncestorSpatialIdx = ComputeChildSpatialIndex(ancestorStarHash, nNodeLevel);

	rInsertCold.nSpatialIdx = nInsertChildSpatialIdx;
	m_arrNodes_Cold[static_cast<uint16_t>(hChildToSplit)].nSpatialIdx = nSplitChildSpatialIdx;
	rAncestorCold.nChildMask |= (1ull << nInsertChildSpatialIdx);
	rAncestorCold.nChildMask |= (1ull << nSplitChildSpatialIdx);
	rAncestorCold.nSpatialIdx = nAncestorSpatialIdx;

	if (nInsertChildSpatialIdx < nSplitChildSpatialIdx)
	{
		InsertChildNode(hAncestorNode, 0, hNodeToInsert);
		InsertChildNode(hAncestorNode, 1, hChildToSplit);
	}
	else
	{
		InsertChildNode(hAncestorNode, 0, hChildToSplit);
		InsertChildNode(hAncestorNode, 1, hNodeToInsert);
	}

	arrChildNodes[nExistingChildIdx] = hAncestorNode;
	arrNodeStack[rNodeStackSize++] = hAncestorNode;
	arrNodeStack[rNodeStackSize++] = hNodeToInsert;
}

bool CReplicatedEntityStarHashTree::ContainsStreamingGroup(
	const AABB_tpl<double>& rBounds,
	const Vec3_tpl<double>& rPos,
	const double fRadius)
{
	return rBounds.min.x < (rPos.x - fRadius)
		&& rBounds.min.y < (rPos.y - fRadius)
		&& rBounds.min.z < (rPos.z - fRadius)
		&& (rPos.x + fRadius) < rBounds.max.x
		&& (rPos.y + fRadius) < rBounds.max.y
		&& (rPos.z + fRadius) < rBounds.max.z;
}

CReplicatedEntityStarHashTree::NodeH CReplicatedEntityStarHashTree::ComputeNearNode(const NodeH hNode, const StarHash& rStarHash)
{
	const SNode_Cold& rNodeCold = m_arrNodes_Cold[static_cast<uint16_t>(hNode)];
	CRY_ASSERT_MESSAGE(
		rNodeCold.nLevel < NEAR_NODE_LEVEL,
		"Can only create Near Nodes for objects above level NEAR_NODE_LEVEL");

	Vec3_tpl<double> vMin = rNodeCold.cellBounds.min;
	Vec3_tpl<double> vMax = rNodeCold.cellBounds.max;

	for (size_t nLevel = rNodeCold.nLevel; nLevel < NEAR_NODE_LEVEL; ++nLevel)
	{
		const uint8_t nChildSpatialIdx = ComputeChildSpatialIndex(rStarHash, nLevel);
		const double dHalfSize = (vMax.x - vMin.x) * 0.5;
		const double dQuarterSize = dHalfSize * 0.5;

		vMin.x += static_cast<double>((nChildSpatialIdx >> 3) & 1u) * dHalfSize + static_cast<double>(nChildSpatialIdx & 1u) * dQuarterSize;
		vMin.y += static_cast<double>((nChildSpatialIdx >> 4) & 1u) * dHalfSize + static_cast<double>((nChildSpatialIdx >> 1) & 1u) * dQuarterSize;
		vMin.z += static_cast<double>((nChildSpatialIdx >> 5) & 1u) * dHalfSize + static_cast<double>((nChildSpatialIdx >> 2) & 1u) * dQuarterSize;
		vMax = vMin + Vec3_tpl<double>(dQuarterSize, dQuarterSize, dQuarterSize);
	}

	return AllocateNode(NEAR_NODE_LEVEL, 0, vMin, vMax);
}

void CReplicatedEntityStarHashTree::InsertObjectIntoNode(
	NodeH* const arrNodeStack,
	size_t nNodeStackSize,
	CigPODWeakPtr<CReplicatedEntity>& pReplicatedEntity,
	const Vec3_tpl<double>& rPos,
	const double fStreamingRadius,
	const uint32_t nStreamedInStateIdx,
	const StarHash& rStarHash)
{
	const NodeH hTargetNode = arrNodeStack[nNodeStackSize - 1];
	SNode_Cold& rTargetCold = m_arrNodes_Cold[static_cast<uint16_t>(hTargetNode)];
	CRY_ASSERT_MESSAGE(
		CompareStarHash(rTargetCold.GetStarHash(), rStarHash, rTargetCold.nLevel) == true,
		"CompareStarHash(rNode_Cold.GetStarHash(), rStarHash, nNodeLevel) == true");

	const uint16_t nObjectPos = InsertObject(hTargetNode, pReplicatedEntity, rPos, fStreamingRadius, nStreamedInStateIdx);

	const Vec3_tpl<double> vObjMin = (rPos - Vec3_tpl<double>(fStreamingRadius)) + Vec3_tpl<double>(kStarHashCoordinateBias);
	const Vec3_tpl<double> vObjMax = (rPos + Vec3_tpl<double>(fStreamingRadius)) + Vec3_tpl<double>(kStarHashCoordinateBias);

	bool bLeafBoundsUpdated = false;
	for (int axis = 0; axis < 3; ++axis)
	{
		if (vObjMin[axis] < rTargetCold.objectBounds.min[axis])
		{
			rTargetCold.objectBounds.min[axis] = vObjMin[axis];
			rTargetCold.arrAxisDefiningObjects[axis] = nObjectPos;
			bLeafBoundsUpdated = true;
		}
		if (vObjMax[axis] > rTargetCold.objectBounds.max[axis])
		{
			rTargetCold.objectBounds.max[axis] = vObjMax[axis];
			rTargetCold.arrAxisDefiningObjects[axis + 3] = nObjectPos;
			bLeafBoundsUpdated = true;
		}
	}

	bool bBoundsExpanded = TryToSplitNodeIntoChildren(hTargetNode);
	if (!bBoundsExpanded && bLeafBoundsUpdated)
	{
		UpdateNodeCullingBounds(hTargetNode);
		bBoundsExpanded = true;
	}

	for (ptrdiff_t i = static_cast<ptrdiff_t>(nNodeStackSize) - 2; i >= 0; --i)
	{
		const NodeH hParentNode = arrNodeStack[i];
		SNode_Cold& rParentCold = m_arrNodes_Cold[static_cast<uint16_t>(hParentNode)];
		if (bBoundsExpanded || rParentCold.arrAxisDefiningObjects[0] == SNode_Cold::INVALID_AXIS_DEFINING_OBJECT)
		{
			bBoundsExpanded = RefreshBounds(hParentNode);
			if (bBoundsExpanded)
			{
				UpdateNodeCullingBounds(hParentNode);
			}
		}

		CRY_ASSERT_MESSAGE(
			rParentCold.objectBounds.ContainsBox(rParentCold.objectBounds),
			"m_arrNodes_Cold[arrNodeStack[i]].objectBounds.ContainsBox(m_arrNodes_Cold[arrNodeStack[i]].objectBounds)");
	}
}

bool CReplicatedEntityStarHashTree::TryToSplitNodeIntoChildren(const NodeH hNode)
{
	SNode_Cold& rNodeCold = m_arrNodes_Cold[static_cast<uint16_t>(hNode)];
	SNode_Hot& rNodeHot = m_arrNodes_Hot[static_cast<uint16_t>(hNode)];
	const uint8_t nLevel = rNodeCold.nLevel;
	const uint16_t nInitialCount = (rNodeHot.arrObjects != nullptr) ? rNodeHot.arrObjects->nObjectCount : 0;

	if (rNodeCold.nNodeWasSplit != 0
		|| nInitialCount <= NEAR_NODE_OBJECT_LIMIT
		|| nLevel < NEAR_NODE_LEVEL
		|| nLevel >= StarHash::NUM_PARENT_LEVELS)
	{
		return false;
	}

	const uint16_t nInitialCapacity = rNodeHot.arrObjects->nCapacity;
	size_t nLastIdx = static_cast<size_t>(nInitialCount) - 1;
	ptrdiff_t nLastDynamicIdx = static_cast<ptrdiff_t>(rNodeHot.arrObjects->nDynamicObjectCount) - 1;

	const double dHalfSize = (rNodeCold.cellBounds.max.x - rNodeCold.cellBounds.min.x) * 0.5;
	const double dQuarterSize = dHalfSize * 0.5;
	const Vec3_tpl<double> vParentMin = rNodeCold.cellBounds.min;

	for (ptrdiff_t objIdx = static_cast<ptrdiff_t>(nInitialCount) - 1; objIdx >= 0; --objIdx)
	{
		SNode_ObjectsHeader* pHeader = rNodeHot.arrObjects;
		CRY_ASSERT_MESSAGE(
			pHeader->nDynamicObjectCount <= pHeader->nObjectCount,
			"m_arrNodes_Hot[hNode].arrObjects->nDynamicObjectCount <= m_arrNodes_Hot[hNode].arrObjects->nObjectCount");

		SNode_ObjectsHeader::SEntry* arrEntries = GetObjectStorage(hNode);
		const SNode_ObjectsHeader::SEntry& rEntry = arrEntries[objIdx];
		CigPODWeakPtr<CReplicatedEntity>* arrEntities = GetReplicatedEntitiesArray(hNode);
		CigPODWeakPtr<CReplicatedEntity>& pEntity = arrEntities[objIdx];
		CRY_ASSERT(pEntity.IsValid());

		const Vec3_tpl<double> vObjPos(rEntry.x, rEntry.y, rEntry.z);
		const double fRadius = rEntry.radius;
		const uint32_t nStreamedInIdx = rEntry.nStreamedInStateIdx;
		const bool bIsDynamic = rEntry.bIsDynamicObject;

		StarHash objStarHash;
		StarHash::s_pEncodeValue(&vObjPos, fRadius, &objStarHash);

		const uint8_t nChildSpatialIdx = ComputeChildSpatialIndex(objStarHash, nLevel);
		const uint64_t nChildMask = 1ull << nChildSpatialIdx;

		Vec3_tpl<double> vChildMin;
		vChildMin.x = vParentMin.x + static_cast<double>((nChildSpatialIdx >> 3) & 1u) * dHalfSize + static_cast<double>(nChildSpatialIdx & 1u) * dQuarterSize;
		vChildMin.y = vParentMin.y + static_cast<double>((nChildSpatialIdx >> 4) & 1u) * dHalfSize + static_cast<double>((nChildSpatialIdx >> 1) & 1u) * dQuarterSize;
		vChildMin.z = vParentMin.z + static_cast<double>((nChildSpatialIdx >> 5) & 1u) * dHalfSize + static_cast<double>((nChildSpatialIdx >> 2) & 1u) * dQuarterSize;
		const Vec3_tpl<double> vChildMax = vChildMin + Vec3_tpl<double>(dQuarterSize, dQuarterSize, dQuarterSize);
		const AABB_tpl<double> childBounds(vChildMin, vChildMax);

		if (!ContainsStreamingGroup(childBounds, vObjPos + Vec3_tpl<double>(kStarHashCoordinateBias), fRadius))
		{
			continue;
		}

		const uint8_t nChildArrayIdx = static_cast<uint8_t>(__popcnt64((nChildMask - 1ull) & rNodeCold.nChildMask));
		if ((rNodeCold.nChildMask & nChildMask) == 0)
		{
			rNodeCold.nChildMask |= nChildMask;
			const NodeH hNewChild = AllocateNode(static_cast<uint8_t>(nLevel + 1), nChildSpatialIdx, vChildMin, vChildMax);
			InsertChildNode(hNode, nChildArrayIdx, hNewChild);
		}

		const NodeH hChildNode = GetChildNodeArray(hNode)[nChildArrayIdx];
		InsertObject(hChildNode, pEntity, vObjPos, fRadius, nStreamedInIdx);

		if (bIsDynamic)
		{
			if (static_cast<size_t>(objIdx) != static_cast<size_t>(nLastDynamicIdx))
			{
				MoveObjectForDelete(hNode, static_cast<uint32_t>(objIdx), static_cast<uint32_t>(nLastDynamicIdx));
			}
			if (static_cast<size_t>(nLastDynamicIdx) != nLastIdx)
			{
				MoveObjectForDelete(hNode, static_cast<uint32_t>(nLastDynamicIdx), static_cast<uint32_t>(nLastIdx));
			}
			--pHeader->nDynamicObjectCount;
			--nLastDynamicIdx;
		}
		else if (static_cast<size_t>(objIdx) != nLastIdx)
		{
			MoveObjectForDelete(hNode, static_cast<uint32_t>(objIdx), static_cast<uint32_t>(nLastIdx));
		}

		--m_objects;
		--nLastIdx;
		--pHeader->nObjectCount;

		ValidateObjectStorageOrdering(hNode);
	}

	if (rNodeHot.arrObjects != nullptr)
	{
		CRY_ASSERT_MESSAGE(
			rNodeHot.arrObjects->nDynamicObjectCount <= rNodeHot.arrObjects->nObjectCount,
			"!m_arrNodes_Hot[hNode].arrObjects || m_arrNodes_Hot[hNode].arrObjects->nDynamicObjectCount <= m_arrNodes_Hot[hNode].arrObjects->nObjectCount");

		const uint32_t nNeededCap = (rNodeHot.arrObjects->nObjectCount + SNode_ObjectsHeader::GROW_STEP - 1) & ~(SNode_ObjectsHeader::GROW_STEP - 1);
		if (nNeededCap == 0)
		{
			CryModuleFree(rNodeHot.arrObjects);
			rNodeHot.arrObjects = nullptr;
		}
		else if (nNeededCap != nInitialCapacity)
		{
			rNodeHot.arrObjects = ReallocObjectStorage(rNodeHot.arrObjects, nNeededCap);
		}
	}

	rNodeCold.nNodeWasSplit = 1;

	const uint32_t nChildCount = GetChildNodeCount(hNode);
	NodeH* const arrChildren = GetChildNodeArray(hNode);
	for (uint32_t i = 0; i < nChildCount; ++i)
	{
		if (RefreshBounds(arrChildren[i]))
		{
			UpdateNodeCullingBounds(arrChildren[i]);
		}
	}

	const bool bRefreshed = RefreshBounds(hNode);
	if (bRefreshed)
	{
		UpdateNodeCullingBounds(hNode);
	}
	return bRefreshed;
}

bool CReplicatedEntityStarHashTree::RefreshBounds(NodeH hNode)
{
	SNode_Cold& rNodeCold = m_arrNodes_Cold[static_cast<uint16_t>(hNode)];
	const AABB_tpl<double> oldObjectBounds = rNodeCold.objectBounds;

	rNodeCold.objectBounds.min = Vec3_tpl<double>(kEmptyBoxMinSentinel, kEmptyBoxMinSentinel, kEmptyBoxMinSentinel);
	rNodeCold.objectBounds.max = Vec3_tpl<double>(kEmptyBoxMaxSentinel, kEmptyBoxMaxSentinel, kEmptyBoxMaxSentinel);
	for (size_t i = 0; i < 6; ++i)
	{
		rNodeCold.arrAxisDefiningObjects[i] = SNode_Cold::INVALID_AXIS_DEFINING_OBJECT;
	}

	const uint32_t nChildCount = GetChildNodeCount(hNode);
	const SNode_ObjectsHeader* pHeader = m_arrNodes_Hot[static_cast<uint16_t>(hNode)].arrObjects;

	if (nChildCount == 0 && pHeader == nullptr)
	{
		UpdateNodeCullingBounds(hNode);
		return false;
	}

	CRY_ASSERT_MESSAGE(pHeader == nullptr || pHeader->nObjectCount > 0, "pHeader == nullptr || pHeader->nObjectCount > 0");

	const NodeH* arrChildNodes = GetChildNodeArray(hNode);
	for (uint32_t childIdx = 0; childIdx < nChildCount; ++childIdx)
	{
		const SNode_Cold& rChildCold = m_arrNodes_Cold[static_cast<uint16_t>(arrChildNodes[childIdx])];
		const uint16_t nMarker = static_cast<uint16_t>(childIdx | SNode_Cold::AXIS_DEFINING_NODE_MARKER);

		for (int axis = 0; axis < 3; ++axis)
		{
			if (rChildCold.objectBounds.min[axis] < rNodeCold.objectBounds.min[axis])
			{
				rNodeCold.arrAxisDefiningObjects[axis] = nMarker;
				rNodeCold.objectBounds.min[axis] = rChildCold.objectBounds.min[axis];
			}
			if (rChildCold.objectBounds.max[axis] > rNodeCold.objectBounds.max[axis])
			{
				rNodeCold.arrAxisDefiningObjects[axis + 3] = nMarker;
				rNodeCold.objectBounds.max[axis] = rChildCold.objectBounds.max[axis];
			}
		}
	}

	if (pHeader != nullptr && pHeader->nObjectCount > 0)
	{
		const SNode_ObjectsHeader::SEntry* arrEntries = GetObjectStorage(hNode);
		for (uint16_t objIdx = 0; objIdx < pHeader->nObjectCount; ++objIdx)
		{
			const SNode_ObjectsHeader::SEntry& rEntry = arrEntries[objIdx];
			const double vPos[3] = { rEntry.x, rEntry.y, rEntry.z };

			for (int axis = 0; axis < 3; ++axis)
			{
				const double fMinVal = (vPos[axis] - rEntry.radius) + kStarHashCoordinateBias;
				const double fMaxVal = (vPos[axis] + rEntry.radius) + kStarHashCoordinateBias;

				if (fMinVal < rNodeCold.objectBounds.min[axis])
				{
					rNodeCold.arrAxisDefiningObjects[axis] = objIdx;
					rNodeCold.objectBounds.min[axis] = fMinVal;
				}
				if (fMaxVal > rNodeCold.objectBounds.max[axis])
				{
					rNodeCold.arrAxisDefiningObjects[axis + 3] = objIdx;
					rNodeCold.objectBounds.max[axis] = fMaxVal;
				}
			}
		}
	}

	return oldObjectBounds.min.x != rNodeCold.objectBounds.min.x
		|| oldObjectBounds.min.y != rNodeCold.objectBounds.min.y
		|| oldObjectBounds.min.z != rNodeCold.objectBounds.min.z
		|| oldObjectBounds.max.x != rNodeCold.objectBounds.max.x
		|| oldObjectBounds.max.y != rNodeCold.objectBounds.max.y
		|| oldObjectBounds.max.z != rNodeCold.objectBounds.max.z;
}

void CReplicatedEntityStarHashTree::UpdateNodeCullingBounds(NodeH hNode)
{
	const SNode_Cold& rNodeCold = m_arrNodes_Cold[static_cast<uint16_t>(hNode)];
	SNode_Hot& rNodeHot = m_arrNodes_Hot[static_cast<uint16_t>(hNode)];

	const Vec3_tpl<double> center = (rNodeCold.objectBounds.min + rNodeCold.objectBounds.max) * 0.5 - Vec3_tpl<double>(kStarHashCoordinateBias);
	double radius = 0.0;
	if (rNodeCold.objectBounds.min.x <= rNodeCold.objectBounds.max.x)
	{
		radius = (rNodeCold.objectBounds.max - rNodeCold.objectBounds.min).GetLength() * 0.5;
	}

	rNodeHot.center_x = center.x;
	rNodeHot.center_y = center.y;
	rNodeHot.center_z = center.z;
	rNodeHot.radius = radius;
}

bool CReplicatedEntityStarHashTree::Remove_Recursive(
	NodeH hNode,
	CigPODWeakPtr<CReplicatedEntity>& pReplicatedEntity,
	const StarHash& rStarHash,
	uint32_t* pStreamedInStateIdx)
{
	CRY_ASSERT(pReplicatedEntity.IsValid());

	if (static_cast<uint16_t>(hNode) == pReplicatedEntity->GetStarHashServiceHandle().hNode)
	{
		return RemoveObject(hNode, pReplicatedEntity, pStreamedInStateIdx);
	}

	SNode_Cold& rNodeCold = m_arrNodes_Cold[static_cast<uint16_t>(hNode)];
	const uint8_t nNodeLevel = rNodeCold.nLevel;
	const uint8_t nSpatialIdx = ComputeChildSpatialIndex(rStarHash, nNodeLevel);
	const uint64_t nChildMask = 1ull << nSpatialIdx;
	const uint8_t nChildArrayIdx = static_cast<uint8_t>(__popcnt64((nChildMask - 1ull) & rNodeCold.nChildMask));

	CRY_ASSERT_MESSAGE((rNodeCold.nChildMask & nChildMask) != 0, "(m_arrNodes_Cold[hNode].nChildMask & nChildMask) != 0");

	NodeH* const arrChildNodes = GetChildNodeArray(hNode);
	const NodeH hChildNode = arrChildNodes[nChildArrayIdx];

	const bool bChildRefreshed = Remove_Recursive(hChildNode, pReplicatedEntity, rStarHash, pStreamedInStateIdx);

	const SNode_Hot& rChildHot = m_arrNodes_Hot[static_cast<uint16_t>(hChildNode)];
	const bool bChildEmpty = (rChildHot.padding == 0) && (rChildHot.arrObjects == nullptr || rChildHot.arrObjects->nObjectCount == 0);

	if (m_arrNodes_Cold[static_cast<uint16_t>(hChildNode)].nLevel < NEAR_NODE_LEVEL)
	{
		if ((rChildHot.arrObjects == nullptr || rChildHot.arrObjects->nObjectCount == 0)
			&& GetChildNodeCount(hChildNode) == 1)
		{
			const uint8_t nChildSpatialIdx = m_arrNodes_Cold[static_cast<uint16_t>(hChildNode)].nSpatialIdx;
			const NodeH hGrandChildNode = GetChildNodeArray(hChildNode)[0];
			GetChildNodeArray(hNode)[nChildArrayIdx] = hGrandChildNode;
			m_arrNodes_Cold[static_cast<uint16_t>(hGrandChildNode)].nSpatialIdx = nChildSpatialIdx;
			ClearChildNodes(hChildNode);
			ReleaseNode(hChildNode);
		}
	}

	bool bRefreshed = false;
	if (bChildRefreshed || bChildEmpty)
	{
		const uint16_t nAxisMarker = static_cast<uint16_t>(nChildArrayIdx | SNode_Cold::AXIS_DEFINING_NODE_MARKER);
		for (size_t i = 0; i < 6; ++i)
		{
			if (m_arrNodes_Cold[static_cast<uint16_t>(hNode)].arrAxisDefiningObjects[i] == nAxisMarker)
			{
				bRefreshed = RefreshBounds(hNode);
				if (bRefreshed)
				{
					UpdateNodeCullingBounds(hNode);
				}
				break;
			}
		}

		if (bChildEmpty)
		{
			m_arrNodes_Cold[static_cast<uint16_t>(hNode)].nChildMask &= ~nChildMask;
			RemoveChildNode(hNode, nChildArrayIdx, hChildNode);
			ReleaseNode(hChildNode);
		}
	}

	if (nNodeLevel >= NEAR_NODE_LEVEL)
	{
		TryToMergeChildrenIntoNode(hNode);
	}

	return bRefreshed;
}

void CReplicatedEntityStarHashTree::TryToMergeChildrenIntoNode(NodeH hNode)
{
	SNode_Hot& rNodeHot = m_arrNodes_Hot[static_cast<uint16_t>(hNode)];
	const uint32_t nChildCount = rNodeHot.padding;
	if (nChildCount == 0)
	{
		return;
	}

	uint32_t nTotalObjectCount = (rNodeHot.arrObjects != nullptr) ? rNodeHot.arrObjects->nObjectCount : 0;
	const NodeH* arrChildNodes = GetChildNodeArray(hNode);

	for (uint32_t childIdx = 0; childIdx < nChildCount; ++childIdx)
	{
		const NodeH hChild = arrChildNodes[childIdx];
		const SNode_Hot& rChildHot = m_arrNodes_Hot[static_cast<uint16_t>(hChild)];
		if (rChildHot.padding != 0)
		{
			return;
		}
		if (rChildHot.arrObjects != nullptr)
		{
			nTotalObjectCount += rChildHot.arrObjects->nObjectCount;
		}
	}

	if (static_cast<double>(nTotalObjectCount) >= static_cast<double>(NEAR_NODE_OBJECT_LIMIT) * kMergeThresholdRatio)
	{
		return;
	}

	for (uint32_t childIdx = 0; childIdx < nChildCount; ++childIdx)
	{
		const NodeH hChild = arrChildNodes[childIdx];
		SNode_Hot& rChildHot = m_arrNodes_Hot[static_cast<uint16_t>(hChild)];
		const SNode_ObjectsHeader* pChildHeader = rChildHot.arrObjects;
		if (pChildHeader != nullptr)
		{
			const SNode_ObjectsHeader::SEntry* arrChildEntries = GetObjectStorage(hChild);
			CigPODWeakPtr<CReplicatedEntity>* arrChildEntities = GetReplicatedEntitiesArray(hChild);
			for (uint16_t objIdx = 0; objIdx < pChildHeader->nObjectCount; ++objIdx)
			{
				const SNode_ObjectsHeader::SEntry& rEntry = arrChildEntries[objIdx];
				const Vec3_tpl<double> vObjPos(rEntry.x, rEntry.y, rEntry.z);
				InsertObject(hNode, arrChildEntities[objIdx], vObjPos, rEntry.radius, rEntry.nStreamedInStateIdx);
			}
			CryModuleFree(rChildHot.arrObjects);
			rChildHot.arrObjects = nullptr;
		}
		ReleaseNode(hChild);
	}

	m_arrNodes_Cold[static_cast<uint16_t>(hNode)].nNodeWasSplit = 0;
	m_arrNodes_Cold[static_cast<uint16_t>(hNode)].nChildMask = 0;
	ClearChildNodes(hNode);
	RefreshBounds(hNode);
	UpdateNodeCullingBounds(hNode);
}

void CReplicatedEntityStarHashTree::QueryObjects_Recursive(
	const NodeH hNode,
	const SQuery& rQuery,
	const size_t nDynamicObjectCount,
	const SDynamicObjectEntry* arrDynamicObjects,
	CIGThreadSafeContainer& rDynamicObjectAllocator)
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

	const size_t nSavedAllocatorPos = rDynamicObjectAllocator.m_nCurrentPos;
	const SNode_Hot& rNodeHot = m_arrNodes_Hot[static_cast<uint16_t>(hNode)];
	const SBubbleCullingInfo_AVX* pBubbles = rQuery.rBubbleCullingInfoAVX;

	const uint32_t nProjectedSizeCullingMask = pBubbles->nProjectedSizeCullingMask;
	const uint32_t nSphereCullingMask = pBubbles->nSphereCullingMask;

	const __m256d eps = _mm256_set1_pd(std::numeric_limits<double>::epsilon());
	const __m256d projConst = _mm256_set1_pd(rQuery.fInRangeFOVScaleSq);
	const __m256d hysteresis = _mm256_set1_pd(rQuery.fInRangeLeaveViewRatioScaleSq);
	const __m256d minProjSize = _mm256_set1_pd(rQuery.fInRangeMinNormalizedRadiusSq);
	const __m256d minDistSq = _mm256_set1_pd(rQuery.fMinRadiusSq);

	const __m256d nodeDx = _mm256_sub_pd(_mm256_set1_pd(rNodeHot.center_x), pBubbles->bubble_center_zs_x);
	const __m256d nodeDy = _mm256_sub_pd(_mm256_set1_pd(rNodeHot.center_y), pBubbles->bubble_center_zs_y);
	const __m256d nodeDz = _mm256_sub_pd(_mm256_set1_pd(rNodeHot.center_z), pBubbles->bubble_center_zs_z);
	const __m256d nodeDistSq = _mm256_add_pd(
		_mm256_add_pd(_mm256_mul_pd(nodeDz, nodeDz), _mm256_mul_pd(nodeDy, nodeDy)),
		_mm256_mul_pd(nodeDx, nodeDx));

	uint32_t nNodeBubbleMask = 0;
	for (size_t i = 0; i < nDynamicObjectCount; ++i)
	{
		const SDynamicObjectEntry& rDyn = arrDynamicObjects[i];
		const double dx = rNodeHot.center_x - rDyn.cullingSpheres.center.x;
		const double dy = rNodeHot.center_y - rDyn.cullingSpheres.center.y;
		const double dz = rNodeHot.center_z - rDyn.cullingSpheres.center.z;
		const double combinedR = rNodeHot.radius + rDyn.cullingSpheres.radius;
		if ((dx * dx + dy * dy + dz * dz) <= (combinedR * combinedR))
		{
			nNodeBubbleMask |= static_cast<uint32_t>(rDyn.cullingConnectionIds);
		}
	}

	if (nProjectedSizeCullingMask != 0 && (nProjectedSizeCullingMask & nNodeBubbleMask) != nProjectedSizeCullingMask)
	{
		const __m256d nodeRSq = _mm256_set1_pd(rNodeHot.radius * rNodeHot.radius);
		const __m256d nodeRSqHyst = _mm256_set1_pd(rNodeHot.radius * rNodeHot.radius * rQuery.fInRangeLeaveViewRatioScaleSq);
		const __m256d denom = _mm256_max_pd(_mm256_mul_pd(nodeDistSq, projConst), eps);
		const __m256d ratio = _mm256_div_pd(nodeRSqHyst, denom);
		const uint32_t projHit = static_cast<uint32_t>(_mm256_movemask_pd(_mm256_cmp_pd(ratio, minProjSize, _CMP_GE_OQ)));
		const uint32_t insideHit = static_cast<uint32_t>(_mm256_movemask_pd(_mm256_cmp_pd(nodeDistSq, nodeRSq, _CMP_LE_OQ)));
		nNodeBubbleMask |= nProjectedSizeCullingMask & (projHit | insideHit);
	}

	if (nSphereCullingMask != 0 && (nSphereCullingMask & nNodeBubbleMask) != nSphereCullingMask)
	{
		const __m256d sumR = _mm256_add_pd(_mm256_set1_pd(rNodeHot.radius), pBubbles->bubble_radius);
		const uint32_t sphereHit = static_cast<uint32_t>(_mm256_movemask_pd(_mm256_cmp_pd(_mm256_mul_pd(sumR, sumR), nodeDistSq, _CMP_GE_OQ)));
		nNodeBubbleMask |= nSphereCullingMask & sphereHit;
	}

	if (nNodeBubbleMask == 0)
	{
		return;
	}

	if (rNodeHot.arrObjects == nullptr)
	{
		const NodeH* arrChildNodes = GetChildNodeArray(hNode);
		const uint32_t nChildCount = rNodeHot.padding;
		for (uint32_t childIdx = 0; childIdx < nChildCount; ++childIdx)
		{
			QueryObjects_Recursive(
				arrChildNodes[childIdx],
				rQuery,
				nDynamicObjectCount,
				arrDynamicObjects,
				rDynamicObjectAllocator);
		}
		return;
	}

	const SNode_ObjectsHeader* pHeader = rNodeHot.arrObjects;
	const size_t nObjectCount = pHeader->nObjectCount;
	const size_t nCombinedDynCap = nDynamicObjectCount + pHeader->nDynamicObjectCount;

	SDynamicObjectEntry* arrAllDynamicObjects = static_cast<SDynamicObjectEntry*>(
		rDynamicObjectAllocator.PushBack(sizeof(SDynamicObjectEntry) * nCombinedDynCap, nullptr, DoNotVerifyCommitRange));
	SDynamicObjectEntry* arrNodeLocalDynamicObjects = static_cast<SDynamicObjectEntry*>(
		rDynamicObjectAllocator.PushBack(sizeof(SDynamicObjectEntry) * nCombinedDynCap, nullptr, DoNotVerifyCommitRange));

	if (nDynamicObjectCount > 0 && arrDynamicObjects != nullptr)
	{
		std::memcpy(arrAllDynamicObjects, arrDynamicObjects, sizeof(SDynamicObjectEntry) * nDynamicObjectCount);
	}

	size_t nTotalDynamicObjects = nDynamicObjectCount;
	SNode_ObjectsHeader::SEntry* arrEntries = GetObjectStorage(hNode);
	CigPODWeakPtr<CReplicatedEntity>* arrEntities = GetReplicatedEntitiesArray(hNode);

	for (size_t objIdx = 0; objIdx < nObjectCount; ++objIdx)
	{
		SNode_ObjectsHeader::SEntry& rEntry = arrEntries[objIdx];
		uint32_t nObjProjectedMask = nProjectedSizeCullingMask;
		uint32_t nObjSphereMask = nSphereCullingMask;
		uint32_t nDynBubbleMask = 0;
		uint32_t nInstanceMask = 0xFu;

		const __m256d objDx = _mm256_sub_pd(_mm256_set1_pd(rEntry.x), pBubbles->bubble_center_zs_x);
		const __m256d objDy = _mm256_sub_pd(_mm256_set1_pd(rEntry.y), pBubbles->bubble_center_zs_y);
		const __m256d objDz = _mm256_sub_pd(_mm256_set1_pd(rEntry.z), pBubbles->bubble_center_zs_z);
		const __m256d objDistSq = _mm256_add_pd(
			_mm256_add_pd(_mm256_mul_pd(objDz, objDz), _mm256_mul_pd(objDy, objDy)),
			_mm256_mul_pd(objDx, objDx));
		const __m256d objRSqClamped = _mm256_max_pd(_mm256_set1_pd(rEntry.radius * rEntry.radius), minDistSq);

		if ((rEntry.nEntityFlags & kEntityFlagInstanced) != 0 && rQuery.bUseInstanceCulling)
		{
			const __m256i entIdVec = _mm256_set1_epi64x(static_cast<int64_t>(rEntry.nEntityId.GetValue()));
			uint32_t matchMask = 0;
			for (size_t s = 0; s < 2; ++s)
			{
				const __m256i cmp = _mm256_cmpeq_epi64(entIdVec, pBubbles->arrStreamInInstanceEntityIds[s]);
				matchMask |= static_cast<uint32_t>(_mm256_movemask_pd(_mm256_castsi256_pd(cmp)));
			}
			if (matchMask == 0)
			{
				continue;
			}
			nInstanceMask = matchMask;
			nObjProjectedMask &= matchMask;
			nObjSphereMask &= matchMask;
		}

		if (nDynamicObjectCount > 0)
		{
			for (size_t j = 0; j < nDynamicObjectCount; ++j)
			{
				const SDynamicObjectEntry& rDyn = arrDynamicObjects[j];
				CRY_ASSERT_MESSAGE(
					rQuery.fDynamicObjectMaxStreamingRadius <= 0.0 || rDyn.cullingSpheres.radius <= rQuery.fDynamicObjectMaxStreamingRadius,
					"rQuery.fDynamicObjectMaxStreamingRadius <= 0 || arrDynamicObjects[j].cullingSpheres.radius <= rQuery.fDynamicObjectMaxStreamingRadius");
				const double dx = rEntry.x - rDyn.cullingSpheres.center.x;
				const double dy = rEntry.y - rDyn.cullingSpheres.center.y;
				const double dz = rEntry.z - rDyn.cullingSpheres.center.z;
				const double combinedR = rEntry.radius + rDyn.cullingSpheres.radius;
				if ((dx * dx + dy * dy + dz * dz) <= (combinedR * combinedR))
				{
					nDynBubbleMask |= static_cast<uint32_t>(rDyn.cullingConnectionIds);
				}
			}
			nDynBubbleMask &= nInstanceMask;
		}

		uint32_t nObjDirectMask = 0;
		if (nObjProjectedMask != 0)
		{
			const __m256d objDenom = _mm256_max_pd(_mm256_mul_pd(objDistSq, projConst), eps);
			const __m256d objRatio = _mm256_div_pd(objRSqClamped, objDenom);
			const uint32_t objProjHit = static_cast<uint32_t>(_mm256_movemask_pd(_mm256_cmp_pd(objRatio, minProjSize, _CMP_GE_OQ)));
			const uint32_t objInsideHit = static_cast<uint32_t>(_mm256_movemask_pd(_mm256_cmp_pd(objDistSq, objRSqClamped, _CMP_LE_OQ)));
			nObjDirectMask = nObjProjectedMask & (objProjHit | objInsideHit);

			if (rEntry.nStreamedInStateIdx != ~0u && nObjDirectMask != nObjProjectedMask)
			{
				const SStreamedInReplicatedEntity& rExistingState = (*rQuery.rStreamedInReplicatedEntities)[rEntry.nStreamedInStateIdx];
				const CigPODWeakPtr<CReplicatedEntity>& pEntity = arrEntities[objIdx];
				CRY_ASSERT(pEntity.IsValid());

				uint32_t nAlreadyStreamedMask = 0;
				for (uint32_t bubbleIdx = 0; bubbleIdx < 4; ++bubbleIdx)
				{
					if ((nObjProjectedMask & (1u << bubbleIdx)) != 0)
					{
						for (uint32_t connIdx = pBubbles->arrConnectionRangeStart[bubbleIdx];
							connIdx != pBubbles->arrConnectionRangeEnd[bubbleIdx];
							++connIdx)
						{
							const SConnectionId& rConnId = (*rQuery.rBubbleConnectionIds)[connIdx];
							if (pEntity->TestBoundToView(rConnId))
							{
								nAlreadyStreamedMask |= (1u << bubbleIdx);
								break;
							}
						}
					}
				}

				if (nObjDirectMask != nAlreadyStreamedMask)
				{
					const __m256d hystRatio = _mm256_div_pd(_mm256_mul_pd(objRSqClamped, hysteresis), objDenom);
					const uint32_t hystHit = static_cast<uint32_t>(_mm256_movemask_pd(_mm256_cmp_pd(hystRatio, minProjSize, _CMP_GE_OQ)));
					nObjDirectMask |= nObjProjectedMask & nAlreadyStreamedMask & hystHit;
				}
				(void)rExistingState;
			}
		}

		if (nObjSphereMask != 0 && (nObjDirectMask & nObjSphereMask) != nObjSphereMask)
		{
			const __m256d sumR = _mm256_add_pd(_mm256_set1_pd(rEntry.radius), pBubbles->bubble_radius);
			const uint32_t sphereHit = static_cast<uint32_t>(_mm256_movemask_pd(_mm256_cmp_pd(_mm256_mul_pd(sumR, sumR), objDistSq, _CMP_GE_OQ)));
			nObjDirectMask |= nObjSphereMask & sphereHit;
		}

		const bool bDynamicOnly = (nDynBubbleMask != 0) && (nObjDirectMask == 0);
		const uint32_t nFinalBubbleMask = nDynBubbleMask | nObjDirectMask;
		if (nFinalBubbleMask == 0)
		{
			continue;
		}

		if (bDynamicOnly && nDynamicObjectCount > 0)
		{
			for (uint32_t bubbleIdx = 0; bubbleIdx < 4; ++bubbleIdx)
			{
				eastl::vector_map<CigPODWeakPtr<CReplicatedEntity>, eastl::vector<CigPODWeakPtr<CReplicatedEntity>>, cig::less<CigPODWeakPtr<CReplicatedEntity>>>* pDynMap =
					pBubbles->pDynamicObjectStreamingInfos[bubbleIdx];
				if (pDynMap == nullptr)
				{
					continue;
				}

				CryAutoLock<CIGCriticalSection> dynLock(*rQuery.rDynamicObjectListLock, CIG_FUNCTION_NAME, true);
				for (size_t j = 0; j < nDynamicObjectCount; ++j)
				{
					const SDynamicObjectEntry& rDyn = arrDynamicObjects[j];
					const double dx = rEntry.x - rDyn.cullingSpheres.center.x;
					const double dy = rEntry.y - rDyn.cullingSpheres.center.y;
					const double dz = rEntry.z - rDyn.cullingSpheres.center.z;
					const double combinedR = rEntry.radius + rDyn.cullingSpheres.radius;
					if ((dx * dx + dy * dy + dz * dz) <= (combinedR * combinedR))
					{
						(*pDynMap)[rDyn.pReplicatedEntity].push_back(arrEntities[objIdx]);
					}
				}
			}
		}

		uint32_t nStreamedInStateIdx = rEntry.nStreamedInStateIdx;
		if (nStreamedInStateIdx == ~0u)
		{
			nStreamedInStateIdx = AddStreamedInState(rQuery, rEntry, hNode, static_cast<uint32_t>(objIdx));
		}

		CRY_ASSERT_MESSAGE(
			nStreamedInStateIdx < rQuery.rStreamedInReplicatedEntities->Size(),
			"nStreamedInStateIdx < rQuery.rStreamedInReplicatedEntities.Size()");

		SStreamedInReplicatedEntity& rState = (*rQuery.rStreamedInReplicatedEntities)[nStreamedInStateIdx];
		rState.bIsStreamedIn = true;

		for (uint32_t bubbleIdx = 0; bubbleIdx < 4; ++bubbleIdx)
		{
			if ((nFinalBubbleMask & (1u << bubbleIdx)) != 0)
			{
				for (uint32_t connIdx = pBubbles->arrConnectionRangeStart[bubbleIdx];
					connIdx != pBubbles->arrConnectionRangeEnd[bubbleIdx];
					++connIdx)
				{
					const SConnectionId& rConnId = (*rQuery.rBubbleConnectionIds)[connIdx];
					const uint16_t nConnIndex = rConnId.GetIndex();
					volatile long long* pWord = reinterpret_cast<volatile long long*>(&rState.accumulateBoundViews.m_bitArray[nConnIndex >> 6]);
					_InterlockedOr64(pWord, 1ll << (nConnIndex & 63));
				}
			}
		}

		if (rQuery.bLocalConnectionIdReadyForStreaming)
		{
			volatile long long* pLocalWord = reinterpret_cast<volatile long long*>(&rState.accumulateBoundViews.m_bitArray[rQuery.nLocalConnectionSlot]);
			_InterlockedOr64(pLocalWord, 1ll << rQuery.nLocalConnectionBit);
		}

		if (rEntry.bIsDynamicObject && rQuery.bUseDynamicObjectCulling && !(rQuery.bPreventDynamicObjectChaining && bDynamicOnly))
		{
			const double maxDynRadius = (rQuery.fDynamicObjectMaxStreamingRadius > 0.0)
				? rQuery.fDynamicObjectMaxStreamingRadius
				: std::numeric_limits<double>::max();
			SDynamicObjectEntry& rAddedDyn = arrAllDynamicObjects[nTotalDynamicObjects++];
			rAddedDyn.pReplicatedEntity = arrEntities[objIdx];
			rAddedDyn.cullingSpheres.center = Vec3_tpl<double>(rEntry.x, rEntry.y, rEntry.z);
			rAddedDyn.cullingSpheres.radius = std::min(rEntry.radius, maxDynRadius);
			rAddedDyn.cullingConnectionIds = static_cast<int>(nFinalBubbleMask);
		}

		if (rState.bIsStreamingGroupHost && rState.pChildStreamingGroupHostData != nullptr)
		{
			const CigPODWeakPtr<CReplicatedEntity>& pEntity = arrEntities[objIdx];
			CRY_ASSERT(pEntity.IsValid());
			const QuatTS_tpl<double> invTransform = pEntity->GetTransform().Get().GetInverted();
			const double invScale = invTransform.s;

			Vec3_tpl<double> localCenters[4];
			for (int b = 0; b < 4; ++b)
			{
				const Vec3_tpl<double> bubbleWorld(
					reinterpret_cast<const double*>(&pBubbles->bubble_center_zs_x)[b],
					reinterpret_cast<const double*>(&pBubbles->bubble_center_zs_y)[b],
					reinterpret_cast<const double*>(&pBubbles->bubble_center_zs_z)[b]);
				localCenters[b] = invTransform * bubbleWorld;
			}

			const __m256d localX = _mm256_set_pd(localCenters[3].x, localCenters[2].x, localCenters[1].x, localCenters[0].x);
			const __m256d localY = _mm256_set_pd(localCenters[3].y, localCenters[2].y, localCenters[1].y, localCenters[0].y);
			const __m256d localZ = _mm256_set_pd(localCenters[3].z, localCenters[2].z, localCenters[1].z, localCenters[0].z);

			for (size_t j = 0; j < nTotalDynamicObjects; ++j)
			{
				SDynamicObjectEntry& rDst = arrNodeLocalDynamicObjects[j];
				const SDynamicObjectEntry& rSrc = arrAllDynamicObjects[j];
				CRY_ASSERT_MESSAGE(
					rQuery.fDynamicObjectMaxStreamingRadius <= 0.0 || rSrc.cullingSpheres.radius <= rQuery.fDynamicObjectMaxStreamingRadius,
					"rQuery.fDynamicObjectMaxStreamingRadius <= 0 || arrNodeDynamicObjects[j].cullingSpheres.radius <= rQuery.fDynamicObjectMaxStreamingRadius");
				rDst.pReplicatedEntity = rSrc.pReplicatedEntity;
				rDst.cullingSpheres.center = invTransform * rSrc.cullingSpheres.center;
				rDst.cullingSpheres.radius = rSrc.cullingSpheres.radius * invScale;
				rDst.cullingConnectionIds = rSrc.cullingConnectionIds;
			}

			rQuery.cullSubHostFunctor(
				rState.pChildStreamingGroupHostData,
				nObjDirectMask,
				nDynBubbleMask,
				localX,
				localY,
				localZ,
				nTotalDynamicObjects,
				arrNodeLocalDynamicObjects,
				rDynamicObjectAllocator);
		}
	}

	const NodeH* arrChildNodes = GetChildNodeArray(hNode);
	const uint32_t nChildCount = rNodeHot.padding;
	for (uint32_t childIdx = 0; childIdx < nChildCount; ++childIdx)
	{
		QueryObjects_Recursive(
			arrChildNodes[childIdx],
			rQuery,
			nTotalDynamicObjects,
			arrAllDynamicObjects,
			rDynamicObjectAllocator);
	}

	rDynamicObjectAllocator.ShrinkTo(nSavedAllocatorPos);
}

uint32_t CReplicatedEntityStarHashTree::AddStreamedInState(
	const SQuery& rQuery,
	SNode_ObjectsHeader::SEntry& rEntry,
	NodeH hNode,
	uint32_t nObjectPos)
{
	const CigPODWeakPtr<CReplicatedEntity>* arrEntities = GetReplicatedEntitiesArray(hNode);
	CRY_ASSERT_MESSAGE(arrEntities[nObjectPos].IsValid(), "GetReplicatedEntitiesArray(hNode)[nObjectPos] != nullptr");

	CryAutoLock<CIGCriticalSection_NonRecursive> lock(*rQuery.rStreamedInReplicatedEntitiesLock, CIG_FUNCTION_NAME, true);

	uint32_t nStreamedInStateIdx = rEntry.nStreamedInStateIdx;
	if (nStreamedInStateIdx == ~0u)
	{
		const CigPODWeakPtr<CReplicatedEntity> pEntity = arrEntities[nObjectPos];
		CRY_ASSERT(pEntity.IsValid());

		SStreamedInReplicatedEntity newState;
		newState.pReplicatedEntity = pEntity;
		newState.bIsStreamedIn = false;
		newState.bIsStreamingGroupHost = pEntity->IsZoneHost() || pEntity->IsUnstreamable();
		newState.bIsUnstreamable = pEntity->IsUnstreamable();
		newState.pChildStreamingGroupHostData = nullptr;

		if (newState.bIsStreamingGroupHost)
		{
			cig::phmap_adapter::node_hash_map<EntityId, SStreamingGroupHostData, cig::hash<EntityId>, cig::equal_to<EntityId>, eastl::allocator>::const_iterator it =
				rQuery.rStreamingGroupsPerHost->find(pEntity->GetEntityId());
			if (it != rQuery.rStreamingGroupsPerHost->end())
			{
				SStreamingGroupHostData& rChildHostData = const_cast<SStreamingGroupHostData&>(it->second);
				if (rChildHostData.nRefCount_ChildStreamingGroupHostData != 0)
				{
					const CigPODWeakPtr<CReplicatedEntity> pCurrentHost = pEntity->GetParent();
					const CigPODWeakPtr<CReplicatedEntity> pOldHost = rChildHostData.pHostReplicatedEntity_DebugOnly;
					CRY_ASSERT_MESSAGE(
						false,
						"The current entity is already referenced as a child of another host. refCount=%u, entityId=%llu, entityName=%s, entityClass=%s, currentHostId=%llucurrentHostName=%s, currentHostClass=%s oldHostId=%lluoldHostName=%s, oldHostClass=%s",
						rChildHostData.nRefCount_ChildStreamingGroupHostData,
						pEntity->GetEntityId().GetValue(),
						pEntity->GetName(),
						pEntity->GetClassName(),
						pCurrentHost.IsValid() ? pCurrentHost->GetEntityId().GetValue() : 0ull,
						pCurrentHost.IsValid() ? pCurrentHost->GetName() : "Unknown",
						pCurrentHost.IsValid() ? pCurrentHost->GetClassName() : "Unknown",
						pOldHost.IsValid() ? pOldHost->GetEntityId().GetValue() : 0ull,
						pOldHost.IsValid() ? pOldHost->GetName() : "Unknown",
						pOldHost.IsValid() ? pOldHost->GetClassName() : "Unknown");
				}
				++rChildHostData.nRefCount_ChildStreamingGroupHostData;
				rChildHostData.pHostReplicatedEntity_DebugOnly = pEntity->GetParent();
				newState.pChildStreamingGroupHostData = &rChildHostData;
			}
		}

		size_t nByteOffset = ~0ull;
		void* pDest = rQuery.rStreamedInReplicatedEntities->m_storage.PushBack(sizeof(SStreamedInReplicatedEntity), &nByteOffset, DoNotVerifyCommitRange);
		*static_cast<SStreamedInReplicatedEntity*>(pDest) = newState;
		_InterlockedOr(reinterpret_cast<volatile long*>(&rEntry.nStreamedInStateIdx), 0);
		nStreamedInStateIdx = static_cast<uint32_t>(nByteOffset / sizeof(SStreamedInReplicatedEntity));
		rEntry.nStreamedInStateIdx = nStreamedInStateIdx;
	}

	return nStreamedInStateIdx;
}

void CReplicatedEntityStarHashTree::UpdateCachedChildStreamingGroupHostData(
	CigPODWeakPtr<CReplicatedEntity>& pReplicatedEntity,
	CIGThreadSafeObjectContainer<SStreamedInReplicatedEntity>& rStreamedInReplicatedEntities,
	SStreamingGroupHostData* pChildStreamingGroupHostData)
{
	CRY_ASSERT(pReplicatedEntity.IsValid());
	const CStarHashServiceHandle handle = pReplicatedEntity->GetStarHashServiceHandle();
	if (handle == CStarHashServiceHandle::INVALID)
	{
		return;
	}

	const uint16_t hNodeToUpdate = handle.hNode;
	CRY_ASSERT_MESSAGE(hNodeToUpdate < m_arrNodes_Hot.size(), "hNodeToClear < m_arrNodes_Hot.size()");
	if (hNodeToUpdate >= m_arrNodes_Hot.size())
	{
		return;
	}

	const SNode_ObjectsHeader* pHeader = m_arrNodes_Hot[hNodeToUpdate].arrObjects;
	CRY_ASSERT_MESSAGE(pHeader != nullptr, "pHeaderToClear != nullptr");
	if (pHeader == nullptr)
	{
		return;
	}

	const uint16_t nObjectPos = handle.nObjectPos;
	CRY_ASSERT_MESSAGE(nObjectPos < pHeader->nObjectCount, "nObjectPosToClear < pHeaderToClear->nObjectCount");
	if (nObjectPos >= pHeader->nObjectCount)
	{
		return;
	}

	CRY_ASSERT_MESSAGE(
		GetReplicatedEntitiesArray(static_cast<NodeH>(hNodeToUpdate))[nObjectPos] == pReplicatedEntity,
		"GetReplicatedEntitiesArray(hNodeToClear)[nObjectPosToClear] == pReplicatedEntity");
	if (GetReplicatedEntitiesArray(static_cast<NodeH>(hNodeToUpdate))[nObjectPos] != pReplicatedEntity)
	{
		return;
	}

	const uint32_t nStreamedInStateIdx = GetObjectStorage(static_cast<NodeH>(hNodeToUpdate))[nObjectPos].nStreamedInStateIdx;
	if (nStreamedInStateIdx == ~0u)
	{
		return;
	}

	SStreamedInReplicatedEntity& rState = rStreamedInReplicatedEntities[nStreamedInStateIdx];
	CRY_ASSERT_MESSAGE(
		rState.pChildStreamingGroupHostData == nullptr,
		"rStreamedInReplicatedEntities[nStreamedInStateIdxToUpdate].pChildStreamingGroupHostData == nullptr");

	if (pChildStreamingGroupHostData->nRefCount_ChildStreamingGroupHostData != 0)
	{
		const CigPODWeakPtr<CReplicatedEntity> pCurrentHost = pReplicatedEntity->GetParent();
		const CigPODWeakPtr<CReplicatedEntity> pOldHost = pChildStreamingGroupHostData->pHostReplicatedEntity_DebugOnly;
		CRY_ASSERT_MESSAGE(
			false,
			"The current entity is already referenced as a child of another host. refCount=%u, entityId=%llu, entityName=%s, entityClass=%s, currentHostId=%llucurrentHostName=%s, currentHostClass=%s oldHostId=%lluoldHostName=%s, oldHostClass=%s",
			pChildStreamingGroupHostData->nRefCount_ChildStreamingGroupHostData,
			pReplicatedEntity->GetEntityId().GetValue(),
			pReplicatedEntity->GetName(),
			pReplicatedEntity->GetClassName(),
			pCurrentHost.IsValid() ? pCurrentHost->GetEntityId().GetValue() : 0ull,
			pCurrentHost.IsValid() ? pCurrentHost->GetName() : "Unknown",
			pCurrentHost.IsValid() ? pCurrentHost->GetClassName() : "Unknown",
			pOldHost.IsValid() ? pOldHost->GetEntityId().GetValue() : 0ull,
			pOldHost.IsValid() ? pOldHost->GetName() : "Unknown",
			pOldHost.IsValid() ? pOldHost->GetClassName() : "Unknown");
	}

	++pChildStreamingGroupHostData->nRefCount_ChildStreamingGroupHostData;
	pChildStreamingGroupHostData->pHostReplicatedEntity_DebugOnly = pReplicatedEntity->GetParent();
	rState.pChildStreamingGroupHostData = pChildStreamingGroupHostData;
}

void CReplicatedEntityStarHashTree::ClearCachedChildStreamingGroupHostData(
	CigPODWeakPtr<CReplicatedEntity>& pReplicatedEntity,
	CIGThreadSafeObjectContainer<SStreamedInReplicatedEntity>& rStreamedInReplicatedEntities,
	SStreamingGroupHostData* pChildStreamingGroupHostDataToClear)
{
	CRY_ASSERT(pReplicatedEntity.IsValid());
	const CStarHashServiceHandle handle = pReplicatedEntity->GetStarHashServiceHandle();
	if (handle == CStarHashServiceHandle::INVALID)
	{
		return;
	}

	const uint16_t hNodeToClear = handle.hNode;
	CRY_ASSERT_MESSAGE(hNodeToClear < m_arrNodes_Hot.size(), "hNodeToClear < m_arrNodes_Hot.size()");
	if (hNodeToClear >= m_arrNodes_Hot.size())
	{
		return;
	}

	const SNode_ObjectsHeader* pHeaderToClear = m_arrNodes_Hot[hNodeToClear].arrObjects;
	CRY_ASSERT_MESSAGE(pHeaderToClear != nullptr, "pHeaderToClear != nullptr");
	if (pHeaderToClear == nullptr)
	{
		return;
	}

	const uint16_t nObjectPosToClear = handle.nObjectPos;
	CRY_ASSERT_MESSAGE(nObjectPosToClear < pHeaderToClear->nObjectCount, "nObjectPosToClear < pHeaderToClear->nObjectCount");
	if (nObjectPosToClear >= pHeaderToClear->nObjectCount)
	{
		return;
	}

	CRY_ASSERT_MESSAGE(
		GetReplicatedEntitiesArray(static_cast<NodeH>(hNodeToClear))[nObjectPosToClear] == pReplicatedEntity,
		"GetReplicatedEntitiesArray(hNodeToClear)[nObjectPosToClear] == pReplicatedEntity");
	if (GetReplicatedEntitiesArray(static_cast<NodeH>(hNodeToClear))[nObjectPosToClear] != pReplicatedEntity)
	{
		return;
	}

	const uint32_t nStreamedInStateIdxToClear = GetObjectStorage(static_cast<NodeH>(hNodeToClear))[nObjectPosToClear].nStreamedInStateIdx;
	if (nStreamedInStateIdxToClear == ~0u)
	{
		return;
	}

	SStreamedInReplicatedEntity& rState = rStreamedInReplicatedEntities[nStreamedInStateIdxToClear];
	CRY_ASSERT_MESSAGE(
		rState.pChildStreamingGroupHostData == pChildStreamingGroupHostDataToClear,
		"rStreamedInReplicatedEntities[nStreamedInStateIdxToClear].pChildStreamingGroupHostData == pChildStreamingGroupHostDataToClear");

	SStreamingGroupHostData* pChildData = rState.pChildStreamingGroupHostData;
	if (pChildData == pChildStreamingGroupHostDataToClear && pChildData != nullptr)
	{
		if (pChildData->nRefCount_ChildStreamingGroupHostData != 1)
		{
			const CigPODWeakPtr<CReplicatedEntity> pCurrentHost = pReplicatedEntity->GetParent();
			const CigPODWeakPtr<CReplicatedEntity> pOldHost = pChildData->pHostReplicatedEntity_DebugOnly;
			CRY_ASSERT_MESSAGE(
				false,
				"The current entity is being referenced more than once by its host(s). refCount=%u, entityId=%llu, entityName=%s, entityClass=%s, currentHostId=%llucurrentHostName=%s, currentHostClass=%s oldHostId=%lluoldHostName=%s, oldHostClass=%s",
				pChildData->nRefCount_ChildStreamingGroupHostData,
				pReplicatedEntity->GetEntityId().GetValue(),
				pReplicatedEntity->GetName(),
				pReplicatedEntity->GetClassName(),
				pCurrentHost.IsValid() ? pCurrentHost->GetEntityId().GetValue() : 0ull,
				pCurrentHost.IsValid() ? pCurrentHost->GetName() : "Unknown",
				pCurrentHost.IsValid() ? pCurrentHost->GetClassName() : "Unknown",
				pOldHost.IsValid() ? pOldHost->GetEntityId().GetValue() : 0ull,
				pOldHost.IsValid() ? pOldHost->GetName() : "Unknown",
				pOldHost.IsValid() ? pOldHost->GetClassName() : "Unknown");
		}
		--pChildData->nRefCount_ChildStreamingGroupHostData;
		pChildData->pHostReplicatedEntity_DebugOnly = pReplicatedEntity->GetParent();
		rState.pChildStreamingGroupHostData = nullptr;
	}
}

CReplicatedEntityStarHashTree::NodeH CReplicatedEntityStarHashTree::ComputeAncestorNode(
	const StarHash& rStarHash0,
	const StarHash& rStarHash1,
	size_t nLevel,
	const AABB_tpl<double>& rCellBounds)
{
	Vec3_tpl<double> vMin = rCellBounds.min;
	Vec3_tpl<double> vMax = rCellBounds.max;
	uint8_t nOutLevel = static_cast<uint8_t>(nLevel);

	while (nLevel < StarHash::NUM_PARENT_LEVELS)
	{
		const uint8_t nIdx0 = ComputeChildSpatialIndex(rStarHash0, nLevel);
		const uint8_t nIdx1 = ComputeChildSpatialIndex(rStarHash1, nLevel);
		if (nIdx0 != nIdx1)
		{
			break;
		}

		const double dHalfSize = (vMax.x - vMin.x) * 0.5;
		const double dQuarterSize = dHalfSize * 0.5;

		vMin.x += static_cast<double>((nIdx0 >> 3) & 1u) * dHalfSize + static_cast<double>(nIdx0 & 1u) * dQuarterSize;
		vMin.y += static_cast<double>((nIdx0 >> 4) & 1u) * dHalfSize + static_cast<double>((nIdx0 >> 1) & 1u) * dQuarterSize;
		vMin.z += static_cast<double>((nIdx0 >> 5) & 1u) * dHalfSize + static_cast<double>((nIdx0 >> 2) & 1u) * dQuarterSize;
		vMax = vMin + Vec3_tpl<double>(dQuarterSize, dQuarterSize, dQuarterSize);

		++nOutLevel;
		++nLevel;
	}

	CRY_ASSERT(nLevel < StarHash::NUM_PARENT_LEVELS);
	return AllocateNode(nOutLevel, 0, vMin, vMax);
}

CReplicatedEntityStarHashTree::NodeH CReplicatedEntityStarHashTree::AllocateNode(
	uint8_t nLevel,
	uint8_t nSpatialIdx,
	const Vec3_tpl<double>& rMin,
	const Vec3_tpl<double>& rMax)
{
	++m_nodes;

	NodeH hResult = NodeH::INVALID;
	if (m_arrNodeFreeList.empty())
	{
		CRY_ASSERT_MESSAGE(m_arrNodes_Cold.size() == m_arrNodes_Hot.size(), "m_arrNodes_Cold.size() == m_arrNodes_Hot.size()");
		hResult = static_cast<NodeH>(m_arrNodes_Cold.size());

		SNode_Cold coldNode{};
		coldNode.nChildMask = 0;
		coldNode.cellBounds = AABB_tpl<double>(
			Vec3_tpl<double>(kEmptyBoxMinSentinel, kEmptyBoxMinSentinel, kEmptyBoxMinSentinel),
			Vec3_tpl<double>(kEmptyBoxMaxSentinel, kEmptyBoxMaxSentinel, kEmptyBoxMaxSentinel));
		coldNode.objectBounds = coldNode.cellBounds;
		for (size_t i = 0; i < 6; ++i)
		{
			coldNode.arrAxisDefiningObjects[i] = SNode_Cold::INVALID_AXIS_DEFINING_OBJECT;
		}
		coldNode.nLevel = 255;
		coldNode.nSpatialIdx = 0;
		coldNode.nNodeWasSplit = 0;
		m_arrNodes_Cold.push_back(coldNode);

		SNode_Hot hotNode{};
		std::memset(&hotNode, 0, sizeof(hotNode));
		m_arrNodes_Hot.push_back(hotNode);
	}
	else
	{
		hResult = m_arrNodeFreeList.back();
		m_arrNodeFreeList.pop_back();
	}

	const AABB_tpl<double> newCellBounds(rMin, rMax);
	CRY_ASSERT_MESSAGE(
		nLevel >= NEAR_NODE_LEVEL || newCellBounds.GetSize().x > kSmallNodeMinSize,
		"nLevel >= NEAR_NODE_LEVEL || AABBw(rMin, rMax).GetSize().x > 8192");

	SNode_Cold& rCold = m_arrNodes_Cold[static_cast<uint16_t>(hResult)];
	rCold.nLevel = nLevel;
	rCold.nSpatialIdx = nSpatialIdx;
	rCold.nNodeWasSplit = 0;
	rCold.nChildMask = 0;
	rCold.cellBounds = newCellBounds;
	rCold.objectBounds.min = Vec3_tpl<double>(kEmptyBoxMinSentinel, kEmptyBoxMinSentinel, kEmptyBoxMinSentinel);
	rCold.objectBounds.max = Vec3_tpl<double>(kEmptyBoxMaxSentinel, kEmptyBoxMaxSentinel, kEmptyBoxMaxSentinel);
	for (size_t i = 0; i < 6; ++i)
	{
		rCold.arrAxisDefiningObjects[i] = SNode_Cold::INVALID_AXIS_DEFINING_OBJECT;
	}

	SNode_Hot& rHot = m_arrNodes_Hot[static_cast<uint16_t>(hResult)];
	std::memset(&rHot, 0, sizeof(rHot));
	return hResult;
}

void CReplicatedEntityStarHashTree::ReleaseNode(NodeH hNode)
{
	const uint16_t nNodeIdx = static_cast<uint16_t>(hNode);
	SNode_Cold& rCold = m_arrNodes_Cold[nNodeIdx];
	SNode_Hot& rHot = m_arrNodes_Hot[nNodeIdx];

	CRY_ASSERT(rHot.padding == 0);
	CRY_ASSERT(rHot.arrObjects == nullptr);
	CRY_ASSERT(rCold.nChildMask == 0);

	--m_nodes;
	rCold.nLevel = 255;
	rCold.nNodeWasSplit = 0;
	std::memset(&rHot, 0, sizeof(rHot));
	m_arrNodeFreeList.push_back(hNode);
}

void CReplicatedEntityStarHashTree::ClearChildNodes(NodeH hNode)
{
	SNode_Hot& rHot = m_arrNodes_Hot[static_cast<uint16_t>(hNode)];
	if (rHot.arrChildrenU != 0)
	{
		if (rHot.padding > SNode_Hot::INPLACE_LIMIT)
		{
			CryModuleFree(reinterpret_cast<void*>(rHot.arrChildrenU >> 16));
		}
		rHot.arrChildrenU = 0;
	}
}

void CReplicatedEntityStarHashTree::InsertChildNode(NodeH hNode, uint8_t nInsertPos, NodeH hChildNode)
{
	SNode_Hot& rHot = m_arrNodes_Hot[static_cast<uint16_t>(hNode)];
	const uint16_t nOldCount = rHot.padding;

	if (nOldCount < SNode_Hot::INPLACE_LIMIT)
	{
		for (uint16_t i = nOldCount; i > nInsertPos; --i)
		{
			rHot.arrChildren_Internal[i] = rHot.arrChildren_Internal[i - 1];
		}
		rHot.arrChildren_Internal[nInsertPos] = hChildNode;
		rHot.padding = nOldCount + 1;
	}
	else if (nOldCount == SNode_Hot::INPLACE_LIMIT)
	{
		const uint16_t nNewCapacity = SNode_ObjectsHeader::GROW_STEP;
		NodeH* pHeapChildren = static_cast<NodeH*>(CryModuleMalloc(sizeof(NodeH) * nNewCapacity));
		std::memset(pHeapChildren, 0, sizeof(NodeH) * nNewCapacity);

		for (uint16_t i = 0; i < nInsertPos; ++i)
		{
			pHeapChildren[i] = rHot.arrChildren_Internal[i];
		}
		pHeapChildren[nInsertPos] = hChildNode;
		for (uint16_t i = nInsertPos; i < nOldCount; ++i)
		{
			pHeapChildren[i + 1] = rHot.arrChildren_Internal[i];
		}

		rHot.arrChildrenU = static_cast<uint64_t>(nOldCount + 1) | (reinterpret_cast<uint64_t>(pHeapChildren) << 16);
	}
	else
	{
		NodeH* pHeapChildren = reinterpret_cast<NodeH*>(rHot.arrChildrenU >> 16);
		const uint32_t nOldAllocCount = (nOldCount + SNode_ObjectsHeader::GROW_STEP - 1) & ~(SNode_ObjectsHeader::GROW_STEP - 1);
		const uint32_t nNewAllocCount = (nOldCount + 1 + SNode_ObjectsHeader::GROW_STEP - 1) & ~(SNode_ObjectsHeader::GROW_STEP - 1);
		if (nNewAllocCount != nOldAllocCount)
		{
			pHeapChildren = static_cast<NodeH*>(CryModuleRealloc(pHeapChildren, sizeof(NodeH) * nNewAllocCount));
		}

		std::memmove(&pHeapChildren[nInsertPos + 1], &pHeapChildren[nInsertPos], sizeof(NodeH) * (nOldCount - nInsertPos));
		pHeapChildren[nInsertPos] = hChildNode;
		rHot.arrChildrenU = static_cast<uint64_t>(nOldCount + 1) | (reinterpret_cast<uint64_t>(pHeapChildren) << 16);
	}

	SNode_Cold& rCold = m_arrNodes_Cold[static_cast<uint16_t>(hNode)];
	for (uint16_t i = nOldCount; i > nInsertPos; --i)
	{
		const uint16_t oldMarker = static_cast<uint16_t>((i - 1) | SNode_Cold::AXIS_DEFINING_NODE_MARKER);
		const uint16_t newMarker = static_cast<uint16_t>(i | SNode_Cold::AXIS_DEFINING_NODE_MARKER);
		for (size_t axis = 0; axis < 6; ++axis)
		{
			if (rCold.arrAxisDefiningObjects[axis] == oldMarker)
			{
				rCold.arrAxisDefiningObjects[axis] = newMarker;
			}
		}
	}
}

void CReplicatedEntityStarHashTree::RemoveChildNode(NodeH hNode, uint8_t nRemovePos, NodeH hChildNode)
{
	(void)hChildNode;
	SNode_Hot& rHot = m_arrNodes_Hot[static_cast<uint16_t>(hNode)];
	NodeH* const arrChildren = GetChildNodeArray(hNode);
	const uint16_t nOldCount = rHot.padding;

	std::memmove(&arrChildren[nRemovePos], &arrChildren[nRemovePos + 1], sizeof(NodeH) * (nOldCount - nRemovePos - 1));
	rHot.padding = nOldCount - 1;
	arrChildren[rHot.padding] = static_cast<NodeH>(0);

	SNode_Cold& rCold = m_arrNodes_Cold[static_cast<uint16_t>(hNode)];
	for (size_t i = nRemovePos; i <= static_cast<size_t>(rHot.padding); ++i)
	{
		const uint16_t nMatchMarker = static_cast<uint16_t>(i | SNode_Cold::AXIS_DEFINING_NODE_MARKER);
		const uint16_t nShiftedMarker = static_cast<uint16_t>((i - 1) | SNode_Cold::AXIS_DEFINING_NODE_MARKER);
		for (size_t axis = 0; axis < 6; ++axis)
		{
			if (rCold.arrAxisDefiningObjects[axis] == nMatchMarker)
			{
				rCold.arrAxisDefiningObjects[axis] = nShiftedMarker;
			}
		}
	}

	const uint16_t nNewCount = rHot.padding;
	if (nNewCount > SNode_Hot::INPLACE_LIMIT)
	{
		NodeH* pHeapChildren = reinterpret_cast<NodeH*>(rHot.arrChildrenU >> 16);
		const uint32_t nOldAllocCount = (nOldCount + SNode_ObjectsHeader::GROW_STEP - 1) & ~(SNode_ObjectsHeader::GROW_STEP - 1);
		const uint32_t nNewAllocCount = (nNewCount + SNode_ObjectsHeader::GROW_STEP - 1) & ~(SNode_ObjectsHeader::GROW_STEP - 1);
		if (nNewAllocCount != nOldAllocCount)
		{
			pHeapChildren = static_cast<NodeH*>(CryModuleRealloc(pHeapChildren, sizeof(NodeH) * nNewAllocCount));
			rHot.arrChildrenU = static_cast<uint64_t>(nNewCount) | (reinterpret_cast<uint64_t>(pHeapChildren) << 16);
		}
	}
	else if (nNewCount == SNode_Hot::INPLACE_LIMIT)
	{
		NodeH* const pHeapChildren = reinterpret_cast<NodeH*>(rHot.arrChildrenU >> 16);
		for (uint16_t i = 0; i < SNode_Hot::INPLACE_LIMIT; ++i)
		{
			rHot.arrChildren_Internal[i] = pHeapChildren[i];
		}
		CryModuleFree(pHeapChildren);
	}
}

uint32_t CReplicatedEntityStarHashTree::GetChildNodeCount(NodeH hNode)
{
	return m_arrNodes_Hot[static_cast<uint16_t>(hNode)].padding;
}

CReplicatedEntityStarHashTree::NodeH* CReplicatedEntityStarHashTree::GetChildNodeArray(NodeH hNode)
{
	SNode_Hot& rHot = m_arrNodes_Hot[static_cast<uint16_t>(hNode)];
	if (rHot.padding == 0)
	{
		return nullptr;
	}
	if (rHot.padding <= SNode_Hot::INPLACE_LIMIT)
	{
		return rHot.arrChildren_Internal;
	}
	return reinterpret_cast<NodeH*>(rHot.arrChildrenU >> 16);
}

void CReplicatedEntityStarHashTree::SwapObjects(NodeH hNode, uint32_t nIndex0, uint32_t nIndex1)
{
	if (nIndex0 == nIndex1)
	{
		return;
	}

	SNode_ObjectsHeader::SEntry* const arrEntries = GetObjectStorage(hNode);
	CigPODWeakPtr<CReplicatedEntity>* const arrEntities = GetReplicatedEntitiesArray(hNode);

	std::swap(arrEntries[nIndex0], arrEntries[nIndex1]);
	std::swap(arrEntities[nIndex0], arrEntities[nIndex1]);

	arrEntities[nIndex0]->SetStarHashServiceHandle(
		CStarHashServiceHandle{ static_cast<uint16_t>(hNode), static_cast<uint16_t>(nIndex0) });
	arrEntities[nIndex1]->SetStarHashServiceHandle(
		CStarHashServiceHandle{ static_cast<uint16_t>(hNode), static_cast<uint16_t>(nIndex1) });

	SNode_Cold& rCold = m_arrNodes_Cold[static_cast<uint16_t>(hNode)];
	for (size_t axis = 0; axis < 6; ++axis)
	{
		if (rCold.arrAxisDefiningObjects[axis] == nIndex1)
		{
			rCold.arrAxisDefiningObjects[axis] = static_cast<uint16_t>(nIndex0);
		}
		else if (rCold.arrAxisDefiningObjects[axis] == nIndex0)
		{
			rCold.arrAxisDefiningObjects[axis] = static_cast<uint16_t>(nIndex1);
		}
	}
}

void CReplicatedEntityStarHashTree::MoveObjectForDelete(NodeH hNode, const uint32_t nObjectToDeleteIdx, const uint32_t nObjectKeepIdx)
{
	CRY_ASSERT_MESSAGE(nObjectToDeleteIdx < nObjectKeepIdx, "nObjectToDeleteIdx < nObjectKeepIdx");

	SNode_ObjectsHeader::SEntry* const arrEntries = GetObjectStorage(hNode);
	CigPODWeakPtr<CReplicatedEntity>* const arrEntities = GetReplicatedEntitiesArray(hNode);

	std::swap(arrEntries[nObjectToDeleteIdx], arrEntries[nObjectKeepIdx]);
	std::swap(arrEntities[nObjectToDeleteIdx], arrEntities[nObjectKeepIdx]);

	arrEntities[nObjectToDeleteIdx]->SetStarHashServiceHandle(
		CStarHashServiceHandle{ static_cast<uint16_t>(hNode), static_cast<uint16_t>(nObjectToDeleteIdx) });
}

uint16_t CReplicatedEntityStarHashTree::InsertObject(
	NodeH hNode,
	CigPODWeakPtr<CReplicatedEntity>& pReplicatedEntity,
	const Vec3_tpl<double>& rPos,
	const double fStreamingRadius,
	uint32_t nStreamedInStateIdx)
{
	++m_objects;
	CRY_ASSERT(pReplicatedEntity.IsValid());

	SNode_Hot& rHot = m_arrNodes_Hot[static_cast<uint16_t>(hNode)];
	const bool bIsMoveable = pReplicatedEntity->IsMoveable();

	uint16_t nObjectPos = 0;
	if (rHot.arrObjects == nullptr)
	{
		rHot.arrObjects = ReallocObjectStorage(nullptr, SNode_ObjectsHeader::GROW_STEP);
		rHot.arrObjects->nObjectCount = 1;
		if (bIsMoveable)
		{
			rHot.arrObjects->nDynamicObjectCount = 1;
		}

		CigPODWeakPtr<CReplicatedEntity>* const arrEntities = GetReplicatedEntitiesArray(hNode);
		SNode_ObjectsHeader::SEntry* const arrEntries = GetObjectStorage(hNode);

		arrEntities[0] = pReplicatedEntity;
		SNode_ObjectsHeader::SEntry& rEntry = arrEntries[0];
		rEntry.x = rPos.x;
		rEntry.y = rPos.y;
		rEntry.z = rPos.z;
		rEntry.radius = fStreamingRadius;
		rEntry.nEntityId = pReplicatedEntity->GetEntityId();
		rEntry.nStreamedInStateIdx = nStreamedInStateIdx;
		rEntry.nEntityFlags = static_cast<uint32_t>(pReplicatedEntity->GetFlags());
		rEntry.bIsDynamicObject = bIsMoveable;

		CRY_ASSERT_MESSAGE(static_cast<uint16_t>(hNode) < 0xFFFFu, "hNode < 0xFFFF");
		pReplicatedEntity->SetStarHashServiceHandle(CStarHashServiceHandle{ static_cast<uint16_t>(hNode), 0 });
		return 0;
	}

	nObjectPos = rHot.arrObjects->nObjectCount;
	rHot.arrObjects->nObjectCount = nObjectPos + 1;
	if (rHot.arrObjects->nObjectCount >= rHot.arrObjects->nCapacity)
	{
		rHot.arrObjects = ReallocObjectStorage(rHot.arrObjects, rHot.arrObjects->nCapacity + SNode_ObjectsHeader::GROW_STEP);
		CRY_ASSERT(rHot.arrObjects->nObjectCount <= rHot.arrObjects->nCapacity);
	}

	CigPODWeakPtr<CReplicatedEntity>* const arrEntities = GetReplicatedEntitiesArray(hNode);
	SNode_ObjectsHeader::SEntry* const arrEntries = GetObjectStorage(hNode);

	arrEntities[nObjectPos] = pReplicatedEntity;
	SNode_ObjectsHeader::SEntry& rEntry = arrEntries[nObjectPos];
	rEntry.x = rPos.x;
	rEntry.y = rPos.y;
	rEntry.z = rPos.z;
	rEntry.radius = fStreamingRadius;
	rEntry.nEntityId = pReplicatedEntity->GetEntityId();
	rEntry.nStreamedInStateIdx = nStreamedInStateIdx;
	rEntry.nEntityFlags = static_cast<uint32_t>(pReplicatedEntity->GetFlags());
	rEntry.bIsDynamicObject = bIsMoveable;

	CRY_ASSERT_MESSAGE(static_cast<uint16_t>(hNode) < 0xFFFFu, "hNode < 0xFFFF");
	CRY_ASSERT_MESSAGE(nObjectPos < 0xFFFFu, "nObjectPos < 0xFFFF");
	pReplicatedEntity->SetStarHashServiceHandle(CStarHashServiceHandle{ static_cast<uint16_t>(hNode), nObjectPos });

	if (bIsMoveable)
	{
		++rHot.arrObjects->nDynamicObjectCount;
		const uint16_t nDynCount = rHot.arrObjects->nDynamicObjectCount;
		if (nDynCount < rHot.arrObjects->nObjectCount)
		{
			if (nDynCount == 1)
			{
				CRY_ASSERT_MESSAGE(arrEntries[0].bIsDynamicObject == false, "arrObjectEntries[0].bIsDynamicObject == false");
				SwapObjects(hNode, nObjectPos, 0);
				ValidateObjectStorageOrdering(hNode);
				return 0;
			}

			const uint16_t nFirstNonDynamicObject = nDynCount - 1;
			CRY_ASSERT_MESSAGE(arrEntries[nFirstNonDynamicObject - 1].bIsDynamicObject == true, "arrObjectEntries[nFirstNonDynamicObject - 1].bIsDynamicObject == true");
			CRY_ASSERT_MESSAGE(arrEntries[nFirstNonDynamicObject].bIsDynamicObject == false, "arrObjectEntries[nFirstNonDynamicObject].bIsDynamicObject == false");
			SwapObjects(hNode, nObjectPos, nFirstNonDynamicObject);
			ValidateObjectStorageOrdering(hNode);
			return nFirstNonDynamicObject;
		}
	}

	ValidateObjectStorageOrdering(hNode);
	return nObjectPos;
}

bool CReplicatedEntityStarHashTree::RemoveObject(
	NodeH hNode,
	CigPODWeakPtr<CReplicatedEntity>& pReplicatedEntity,
	uint32_t* pStreamedInStateIdx)
{
	CRY_ASSERT_MESSAGE(static_cast<uint16_t>(hNode) < 0xFFFFu, "hNode < 0xFFFF");
	--m_objects;

	SNode_Hot& rHot = m_arrNodes_Hot[static_cast<uint16_t>(hNode)];
	SNode_ObjectsHeader* const pHeader = rHot.arrObjects;
	CRY_ASSERT(pReplicatedEntity.IsValid());
	const bool bIsMoveable = pReplicatedEntity->IsMoveable();

	SNode_ObjectsHeader::SEntry* const arrObjectEntries = GetObjectStorage(hNode);
	CigPODWeakPtr<CReplicatedEntity>* const arrReplicatedEntities = GetReplicatedEntitiesArray(hNode);

	const uint16_t nRemovedObjectPos = pReplicatedEntity->GetStarHashServiceHandle().nObjectPos;
	CRY_ASSERT_MESSAGE(nRemovedObjectPos < 0xFFFFu, "nRemovedObjectPos < 0xFFFF");
	CRY_ASSERT_MESSAGE(nRemovedObjectPos < pHeader->nObjectCount, "nRemovedObjectPos < pObjectsHeader->nObjectCount");
	CRY_ASSERT_MESSAGE(arrReplicatedEntities[nRemovedObjectPos] == pReplicatedEntity, "arrReplicatedEntities[nRemovedObjectPos] == pReplicatedEntity");

	const uint32_t nOldStreamedInStateIdx = arrObjectEntries[nRemovedObjectPos].nStreamedInStateIdx;
	CRY_ASSERT_MESSAGE(
		nOldStreamedInStateIdx == ~0u || pStreamedInStateIdx != nullptr,
		"arrObjectEntries[nRemovedObjectPos].nStreamedInStateIdx == ~0 || pStreamedInStateIdx != nullptr");
	if (pStreamedInStateIdx != nullptr)
	{
		*pStreamedInStateIdx = nOldStreamedInStateIdx;
	}

	const uint32_t nLastObjectPos = static_cast<uint32_t>(pHeader->nObjectCount - 1);
	SwapObjects(hNode, nRemovedObjectPos, nLastObjectPos);
	pReplicatedEntity->SetStarHashServiceHandle(CStarHashServiceHandle::INVALID);
	--pHeader->nObjectCount;

	if (bIsMoveable)
	{
		CRY_ASSERT_MESSAGE(pHeader->nDynamicObjectCount > 0, "pObjectsHeader->nDynamicObjectCount > 0");
		const uint16_t nLastDynamicObjectPos = --pHeader->nDynamicObjectCount;
		if (nLastDynamicObjectPos < pHeader->nObjectCount && nRemovedObjectPos != nLastDynamicObjectPos)
		{
			CRY_ASSERT_MESSAGE(nLastDynamicObjectPos > 0, "nLastDynamicObjectPos > 0");
			CRY_ASSERT_MESSAGE(pHeader->nDynamicObjectCount < pHeader->nObjectCount, "rNode.arrObjects->nDynamicObjectCount < rNode.arrObjects->nObjectCount");
			CRY_ASSERT_MESSAGE(arrObjectEntries[nRemovedObjectPos].bIsDynamicObject == false, "arrObjectEntries[nRemovedObjectPos].bIsDynamicObject == false");
			CRY_ASSERT_MESSAGE(arrObjectEntries[nLastDynamicObjectPos].bIsDynamicObject == true, "arrObjectEntries[nLastDynamicObjectPos].bIsDynamicObject == true");
			SwapObjects(hNode, nLastDynamicObjectPos, nRemovedObjectPos);
		}
	}

	ValidateObjectStorageOrdering(hNode);

	if (pHeader->nObjectCount == 0)
	{
		CRY_ASSERT_MESSAGE(pHeader->nDynamicObjectCount == 0, "pObjectsHeader->nDynamicObjectCount == 0");
		CryModuleFree(pHeader);
		rHot.arrObjects = nullptr;
	}
	else if (pHeader->nCapacity - pHeader->nObjectCount > 10)
	{
		rHot.arrObjects = ReallocObjectStorage(pHeader, pHeader->nCapacity - SNode_ObjectsHeader::GROW_STEP);
	}

	const SNode_Cold& rCold = m_arrNodes_Cold[static_cast<uint16_t>(hNode)];
	for (size_t axis = 0; axis < 6; ++axis)
	{
		if (rCold.arrAxisDefiningObjects[axis] == nLastObjectPos)
		{
			const bool bRefreshed = RefreshBounds(hNode);
			if (bRefreshed)
			{
				UpdateNodeCullingBounds(hNode);
			}
			return bRefreshed;
		}
	}

	return false;
}

CReplicatedEntityStarHashTree::SNode_ObjectsHeader* CReplicatedEntityStarHashTree::ReallocObjectStorage(
	SNode_ObjectsHeader* pOldHeader,
	uint32_t nNewCapacity)
{
	CRY_ASSERT_MESSAGE(nNewCapacity > 0, "nNewCapacity > 0");

	const size_t nEntryStride = sizeof(SNode_ObjectsHeader::SEntry) + sizeof(CigPODWeakPtr<CReplicatedEntity>);
	const size_t nAllocSize = sizeof(SNode_ObjectsHeader) + static_cast<size_t>(nNewCapacity) * nEntryStride;

	SNode_ObjectsHeader* pNewHeader = static_cast<SNode_ObjectsHeader*>(CryModuleMalloc(nAllocSize));
	std::memset(pNewHeader, 0, nAllocSize);
	pNewHeader->nCapacity = static_cast<uint16_t>(nNewCapacity);

	if (pOldHeader != nullptr)
	{
		const uint32_t nCopyCount = std::min<uint32_t>(pOldHeader->nCapacity, nNewCapacity);
		pNewHeader->nObjectCount = pOldHeader->nObjectCount;
		pNewHeader->nDynamicObjectCount = pOldHeader->nDynamicObjectCount;

		SNode_ObjectsHeader::SEntry* pDstEntries = reinterpret_cast<SNode_ObjectsHeader::SEntry*>(pNewHeader + 1);
		const SNode_ObjectsHeader::SEntry* pSrcEntries = reinterpret_cast<const SNode_ObjectsHeader::SEntry*>(pOldHeader + 1);
		std::memcpy(pDstEntries, pSrcEntries, sizeof(SNode_ObjectsHeader::SEntry) * nCopyCount);

		CigPODWeakPtr<CReplicatedEntity>* pDstEntities = reinterpret_cast<CigPODWeakPtr<CReplicatedEntity>*>(pDstEntries + nNewCapacity);
		const CigPODWeakPtr<CReplicatedEntity>* pSrcEntities = reinterpret_cast<const CigPODWeakPtr<CReplicatedEntity>*>(pSrcEntries + pOldHeader->nCapacity);
		std::memcpy(pDstEntities, pSrcEntities, sizeof(CigPODWeakPtr<CReplicatedEntity>) * nCopyCount);

		CryModuleFree(pOldHeader);
	}

	return pNewHeader;
}

CReplicatedEntityStarHashTree::SNode_ObjectsHeader::SEntry* CReplicatedEntityStarHashTree::GetObjectStorage(NodeH hNode)
{
	SNode_ObjectsHeader* const pHeader = m_arrNodes_Hot[static_cast<uint16_t>(hNode)].arrObjects;
	return (pHeader != nullptr) ? reinterpret_cast<SNode_ObjectsHeader::SEntry*>(pHeader + 1) : nullptr;
}

CigPODWeakPtr<CReplicatedEntity>* CReplicatedEntityStarHashTree::GetReplicatedEntitiesArray(NodeH hNode)
{
	SNode_ObjectsHeader* const pHeader = m_arrNodes_Hot[static_cast<uint16_t>(hNode)].arrObjects;
	if (pHeader == nullptr)
	{
		return nullptr;
	}
	SNode_ObjectsHeader::SEntry* const pEntries = reinterpret_cast<SNode_ObjectsHeader::SEntry*>(pHeader + 1);
	return reinterpret_cast<CigPODWeakPtr<CReplicatedEntity>*>(pEntries + pHeader->nCapacity);
}
