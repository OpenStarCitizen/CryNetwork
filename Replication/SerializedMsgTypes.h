#pragma once

#include <cstdint>
#include <EASTL/fixed_vector.h>

#include "CigTrace/CigTrace.h"
#include "CryEntitySystem/IEntity.h"
#include "CryString/CryString.h"
#include "Serialized/BitStream.h"
#include "Serialized/SerializedStream.h"

using CFixedEntityIdVector = eastl::fixed_vector<EntityId, 16>;

struct SMsgUnbindBatch
{
	uint32_t m_batchId = 0;
	CFixedEntityIdVector m_entities;
};

struct alignas(8) SMsgAuthorityChangeBatch
{
	uint32_t m_batchId = 0;
	CFixedEntityIdVector m_entities;
	bool m_shouldHaveAuthority = false;
};

struct SStowRequest
{
	EntityId entityId = INVALID_ENTITYID;
	SInventoryId inventoryId;
	CryStringT<char> rank;
	uint32_t occupancy = 0;
	SEntityLocationInfo location;
	EntityGraph::EPurpose purpose = static_cast<EntityGraph::EPurpose>(0);
	STraceId traceId;
	SInventoryConfiguration inventoryConfig;
	CryStringT<char> topic;
	CryStringT<char> serviceId;
	CryStringT<char> shardId;
	CryStringT<char> commandId;
};

struct SEntityTeleportResult
{
	CryGUID m_requestId;
	EEntityTeleportResultCode m_resultCode = static_cast<EEntityTeleportResultCode>(0);
};

template <typename TStruct>
struct SSerializedMetaData;

template <>
struct SSerializedMetaData<SMsgUnbindBatch>
{
	template <typename TVisitor, typename TInstance>
	static void VisitStruct(TVisitor& visitor, TInstance& instance)
	{
		if constexpr (TVisitor::IsWriter)
		{
			visitor.GetStream().WriteVarInt(instance.m_batchId);
		}
		else
		{
			visitor.GetStream().ReadVarInt(instance.m_batchId);
		}
		SerializedSerialize(visitor, "m_entities", instance.m_entities);
	}
};

template <>
struct SSerializedMetaData<SMsgAuthorityChangeBatch>
{
	template <typename TVisitor, typename TInstance>
	static void VisitStruct(TVisitor& visitor, TInstance& instance)
	{
		if constexpr (TVisitor::IsWriter)
		{
			visitor.GetStream().WriteVarInt(instance.m_batchId);
		}
		else
		{
			visitor.GetStream().ReadVarInt(instance.m_batchId);
		}
		SerializedSerialize(visitor, "m_entities", instance.m_entities);
		if constexpr (TVisitor::IsWriter)
		{
			visitor.GetStream().WriteBit(instance.m_shouldHaveAuthority);
		}
		else
		{
			instance.m_shouldHaveAuthority = visitor.GetStream().ReadBit();
		}
	}
};

template <>
struct SSerializedMetaData<SStowRequest>
{
	template <typename TVisitor, typename TInstance>
	static void VisitStruct(TVisitor& visitor, TInstance& instance)
	{
		SSerializedMetaData<EntityId>::AcceptVisitor(visitor, "entityId", instance.entityId);
		SSerializedMetaData<SInventoryId>::VisitStruct(visitor, instance.inventoryId);
		SSerializedMetaData<CryStringT<char>>::AcceptVisitor(visitor, "rank", instance.rank);
		if constexpr (TVisitor::IsWriter)
		{
			visitor.GetStream().WriteAlignedUInt32(instance.occupancy);
		}
		else
		{
			visitor.GetStream().ReadAlignedUInt32(instance.occupancy);
		}
		SSerializedMetaData<SEntityLocationInfo>::VisitStruct(visitor, instance.location);
		SerializedSerialize(visitor, "purpose", instance.purpose);
		SerializedSerialize(visitor, "uTraceId", instance.traceId.uTraceId);
		SerializedSerialize(visitor, "uTraceParentId", instance.traceId.uTraceParentId);
		SerializedSerialize(visitor, "uSpanId", instance.traceId.uSpanId);
		SerializedSerialize(visitor, "uParentSpanId", instance.traceId.uParentSpanId);
		SSerializedMetaData<SInventoryId>::VisitStruct(visitor, instance.inventoryConfig.id);
		SSerializedMetaData<EntityId>::AcceptVisitor(visitor, "ownerId", instance.inventoryConfig.ownerId);
		SSerializedMetaData<CryStringT<char>>::AcceptVisitor(visitor, "topic", instance.topic);
		SSerializedMetaData<CryStringT<char>>::AcceptVisitor(visitor, "serviceId", instance.serviceId);
		SSerializedMetaData<CryStringT<char>>::AcceptVisitor(visitor, "shardId", instance.shardId);
		SSerializedMetaData<CryStringT<char>>::AcceptVisitor(visitor, "commandId", instance.commandId);
	}
};

template <>
struct SSerializedMetaData<SEntityTeleportResult>
{
	template <typename TVisitor, typename TInstance>
	static void VisitStruct(TVisitor& visitor, TInstance& instance)
	{
		SSerializedMetaData<CryGUID>::AcceptVisitor(visitor, "m_requestId", instance.m_requestId);
		SerializedSerialize(visitor, "m_resultCode", instance.m_resultCode);
	}
};
