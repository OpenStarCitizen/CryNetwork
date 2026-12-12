#pragma once

#include <atomic>

#include <cmath>
#include <cstdint>
#include <memory>
#include <type_traits>
#include <utility>
#include <vector>
#include <EASTL/fixed_vector.h>
#include <EASTL/span.h>
#include <EASTL/vector.h>

#include "CigAssert.h"
#include "CigBitSet.h"
#include "CigDynamicBitSet.h"
#include "CigError/CigResult.h"
#include "CigPODWeakPtr.h"
#include "CryEntitySystem/IEntity.h"
#include "CryEntitySystem/IEntityNetworkComponent.h"
#include "CryNetwork/INetwork.h"
#include "CryString/CryString.h"
#include "CrySystem/ITimer.h"
#include "CrySystem/TimeValue.h"
#include "Multithreading/CigCriticalSection.h"
#include "Gateway/ConnectionIdManager.h"
#include "Replication/EntityPtrsByEntityId.h"
#include "Replication/HostType.h"
#include "Replication/ReplicatedEntityClassRegistry.h"
#include "Replication/ReplicatedEntityLookupId.h"
#include "Replication/ReplicationDefs.h"
#include <Network/SequenceNumber.h>
#include "Serialized/SerializedBuffer.h"
#include "Serialized/SerializedEntityLayout.h"
#include "Services/StarHashService.h"
#include "TempAllocator/TempAllocator.h"
#include "Utils/INetworkComponentPtr_NoSpawnChecks.h"
#include "ValidatedType.h"

class CReplicatedEntity;
class CReplicationModel;
class CSerializedStreamReader;
class CSerializedStreamWriter;
class CStarHashService;
struct IEntitySnapshot;
struct IReplicationView;
struct SEntitySpawnParams;
struct SNetworkBindParams;
struct SNetworkNodeId;
struct SRemoteMethodCall;
struct STokenRequestParams;

using EReplicatedEntityHandle = CEntityComponentNetworkPtrWrapper::EStorage;
using TReplicatedEntitySignature = uint32_t;
using TReplicatedEntityModifiers = uint32_t;
using TReplicatedEntitySequenceNumber = CSequenceNumber<uint32_t>;
using CReplicatedEntityWeakPtr = CigPODWeakPtr<CReplicatedEntity>;
using CReplicatedEntityWeakConstPtr = CigPODWeakPtr<const CReplicatedEntity>;
using TReplicatedEntityWeakPtrTmpArray = std::vector<CigPODWeakPtr<CReplicatedEntity>, TempAllocator<CigPODWeakPtr<CReplicatedEntity>>>;
using TReplicatedEntityPtrThreadSafeList = CIGThreadSafeObjectContainer<CigPODWeakPtr<CReplicatedEntity>>;
using TReplicatedEntityPtrsByEntityId = CEntityPtrsByEntityId<CigPODWeakPtr<const CReplicatedEntity>, 16>;

enum EReplicatedEntityModifiers : TReplicatedEntityModifiers
{
	SuspendedPlayer = 0x1,
	Removing = 0x2,
	LayoutClientFinal = 0x4,
	LayoutServerFinal = 0x8,
	HasPotentialViewBindChange = 0x10,
	ToGameDirty = 0x20,
	FlushToGame = 0x40,
	PotentialEviction = 0x80,
	LayoutChanged = 0x100,
	ForceStreamIn = 0x200,
	OrphanRoot = 0x400,
	StreamingRoot = 0x800,
	PotentialAuthorityChange = 0x1000,
	RuntimeTerritory = 0x10000,
};

enum ENetworkDirtyFlags : uint16_t
{
	eENDF_None = 0,
	eENDF_Flags = 0x1,
	eENDF_Position = 0x2,
	eENDF_Rotation = 0x4,
	eENDF_Scale = 0x8,
	eENDF_Parent = 0x10,
	eENDF_ReplicatedTags = 0x20,
	eENDF_IsStreamingGroupRoot = 0x40,
	eENDF_StreamingGroupRadius = 0x80,
	eENDF_OwnerId = 0x100,
	eENDF_OwnershipLastStatusChangeTime = 0x200,
	eENDF_OwnershipStatus = 0x400,
	eENDF_Variables = 0x800,
	eENDF_ParentAndTransform = eENDF_Position | eENDF_Rotation | eENDF_Scale | eENDF_Parent,
	eENDF_AllProperties = 0x7FF,
	eENDF_All = 0xFFF,
};

struct SNetEntitySignature
{
	SNetEntitySignature() = default;
	explicit SNetEntitySignature(const CSerializedEntityLayout& layout);

	uint32_t ExtractLayoutHashForHostType(EHostType hostType) const
	{
		return (hostType == EHostType::GameClient) ? m_clientLayoutHash : m_serverLayoutHash;
	}

	uint32_t m_clientLayoutHash = 0;
	uint32_t m_serverLayoutHash = 0;
};

struct SStowPolicyCache
{
	bool UpdateIndex(const CSerializedEntityLayout& layout);
	void ReadFromSerializedVariable(const CSerializedEntityLayout& layout);
	bool WriteToSerializedVariable(CSerializedEntityLayout& variables);

	SAutoStowPolicy m_policy;
	uint16_t m_index = 0xFFFF;
	bool m_deferredWrite = false;
	uint32_t m_crc = 0;
	CTimeValue m_lastExpiryTime;
};

struct SReplicatedEntityBlockCreator
{
	explicit SReplicatedEntityBlockCreator(size_t count);
	~SReplicatedEntityBlockCreator();

	CigPODWeakPtr<CReplicatedEntity> CreateNext(
		SNetworkBindParams&& bindParams,
		const SConnectionId& createdBy,
		CSequenceNumber<uint32_t> initialSequence);

	void* NextAddress();

	eastl::vector<void*, eastl::allocator> m_associatedAddresses;
	uint32_t m_next = 0;
};

class CReplicatedEntity
{
public:
	static constexpr uint16_t kNumPropertyDirtyFlags = 11;
	static constexpr uint16_t s_parentAndTransformDirtyFlags = eENDF_ParentAndTransform;

	struct SParentUpdateParams
	{
		const CigPODWeakPtr<CReplicatedEntity> m_pParentRepEnt;
		const SParentAndTransform* m_parentAndTransform;
		const uint16_t m_dirtyFlags;
		const bool m_updateDirtyPropertySequenceNumbers;
	};

	struct SReadUpdateReturn
	{
		SParentAndTransform m_parentAndTransform;
		uint16_t m_validatedDirtyFlags = 0;
	};

	struct SSequenceInfo
	{
		CSequenceNumber<uint32_t> m_sequenceNumber;
		uint32_t m_lastModifiedByIndexAndSalt = 0xFFFFFFFFu;
	};

	struct STokenHolder
	{
		SNetworkNodeId m_networkNodeId;
		uint16_t m_requestId = 0;
	};

	struct SReleaseTokenSuccess
	{
		SNetworkNodeId m_networkNodeId;
		uint16_t m_requestId = 0;
	};

	struct SReleaseTokenFailure
	{
		bool m_shouldDefaultToAuthority = false;
	};

	struct SStarHashEntry
	{
		StarHash m_starHash;
		EntityId m_hostEntityId;
	};

	static void operator delete(void* pToFree);

	CReplicatedEntity(
		EntityId entityId,
		std::weak_ptr<IReplicationView> pAuthoritativeView,
		const SConnectionId& createdBy,
		CSerializedStreamReader& reader);

	CReplicatedEntity(
		SNetworkBindParams&& bindParams,
		const SConnectionId& createdBy,
		CSequenceNumber<uint32_t> initialSequence);

	~CReplicatedEntity();

	SNetworkBindParams CopyBindParams() const
	{
		SNetworkBindParams result;
		result.m_entityId = m_entityId;
		result.m_components = m_components;
		result.m_properties.m_transform = m_transform;
		result.m_properties.m_parentId = m_parentId;
		result.m_properties.m_parentAttachId = m_parentAttachId;
		result.m_properties.m_flags = m_flags;
		result.m_properties.m_streamingGroupRadius = m_streamingGroupRadius;
		result.m_properties.m_replicatedTags = m_replicatedTags;
		result.m_properties.m_ownership = m_ownership;
		result.m_layout = m_layout;
		result.m_entityClassCRC = m_entityClassCRC;
		return result;
	}

	EntityId GetEntityId() const
	{
		return m_entityId;
	}

	EntityId GetId() const
	{
		return m_entityId;
	}

	EEntityFlags GetFlags() const
	{
		return m_flags;
	}

	void SetFlags(uint32_t flags)
	{
		m_flags = static_cast<EEntityFlags>(m_flags | flags);
	}

	void AddFlags(uint32_t flags)
	{
		m_flags = static_cast<EEntityFlags>(m_flags | flags);
	}

	void ClearFlags(uint32_t flags)
	{
		m_flags = static_cast<EEntityFlags>(m_flags & ~flags);
	}

	void RemoveFlags(uint32_t flags)
	{
		m_flags = static_cast<EEntityFlags>(m_flags & ~flags);
	}

	void ResetFlag(uint32_t flag)
	{
		m_flags = static_cast<EEntityFlags>(m_flags & ~flag);
	}

	void ResetIsEditorEntity()
	{
		ResetFlag(ENTITY_FLAG_EDITOR_UNREMOVABLE);
	}

	bool HasFlags(uint32_t flags) const
	{
		return (static_cast<uint32_t>(m_flags) & flags) == flags;
	}

	bool CheckFlagsAny(uint32_t flags) const
	{
		return (static_cast<uint32_t>(m_flags) & flags) != 0;
	}

	TReplicatedEntityModifiers GetModifiers() const
	{
		return m_modifiers;
	}

	void SetModifier(TReplicatedEntityModifiers modifier)
	{
		m_modifiers |= modifier;
	}

	void AddModifiers(TReplicatedEntityModifiers modifiers)
	{
		m_modifiers |= modifiers;
	}

	void ClearModifier(TReplicatedEntityModifiers modifier)
	{
		m_modifiers &= ~modifier;
	}

	void RemoveModifiers(TReplicatedEntityModifiers modifiers)
	{
		m_modifiers &= ~modifiers;
	}

	void ResetRuntimeFlag(TReplicatedEntityModifiers flag)
	{
		m_modifiers &= ~flag;
	}

	bool HasModifier(TReplicatedEntityModifiers modifier) const
	{
		return (m_modifiers & modifier) == modifier;
	}

	bool CheckModifiersAny(TReplicatedEntityModifiers modifiers) const
	{
		return (m_modifiers & modifiers) != 0;
	}

	uint16_t GetTerritoryIndex() const
	{
		return m_territoryIndex;
	}

	void SetTerritoryIndex(uint16_t territoryIndex)
	{
		m_territoryIndex = territoryIndex;
	}

	uint16_t GetToNetworkDirtyFlags() const
	{
		return m_toNetworkDirtyFlags;
	}

	void AddToNetworkDirtyFlags(uint16_t flags)
	{
		m_toNetworkDirtyFlags |= flags;
	}

	void ClearToNetworkDirtyFlags()
	{
		m_toNetworkDirtyFlags = 0;
	}

	uint16_t GetToGameDirtyFlags() const
	{
		return m_toGameDirtyFlags;
	}

	void AddToGameDirtyFlags(uint16_t flags)
	{
		m_toGameDirtyFlags |= flags;
	}

	void ClearToGameDirtyFlags()
	{
		m_toGameDirtyFlags = 0;
	}

	void ClearToNetworkDirtyVariables()
	{
		m_layout.GetDirtyToNetworkList().ResetAll();
	}

	void ClearToGameDirtyVariables()
	{
		m_layout.GetDirtyToGameList().ResetAll();
	}

	SReplicatedEntityLookupId GetReplicatedEntityLookupId() const
	{
		return m_lookupId;
	}

	SReplicatedEntityLookupId GetLookupId() const
	{
		return m_lookupId;
	}

	void SetReplicatedEntityLookupId(SReplicatedEntityLookupId lookupId)
	{
		m_lookupId = lookupId;
	}

	const SReplicatedEntityClass* GetClass() const
	{
		return m_pClass;
	}

	const char* GetClassName() const
	{
		return m_pClass->GetName();
	}

	const char* GetEntityClassName() const;

	uint32_t GetClassId() const
	{
		return m_entityClassCRC;
	}

	uint32_t GetEntityClassCRC() const
	{
		return m_entityClassCRC;
	}

	const char* GetName() const;

	EntityId GetParentId() const
	{
		return m_parentId;
	}

	uint32_t GetParentAttachId() const
	{
		return m_parentAttachId;
	}

	void SetParentAttachId(uint32_t attachId)
	{
		m_parentAttachId = attachId;
	}

	CigPODWeakPtr<CReplicatedEntity> GetParent()
	{
		return m_pParent;
	}

	CigPODWeakPtr<const CReplicatedEntity> GetParent() const
	{
		return m_pParent;
	}

	const std::vector<CigPODWeakPtr<CReplicatedEntity>>& GetChildren() const
	{
		return m_children;
	}

	CigPODWeakPtr<CReplicatedEntity> GetReplicationRoot() const
	{
		if (m_pReplicationRootCached.IsValid())
		{
			return m_pReplicationRootCached;
		}
		return GetReplicationRootUnCached();
	}

	CigPODWeakPtr<const CReplicatedEntity> GetAuthorityRoot() const;

	const CValidatedType<double, &ValidatedRadiusDefaultInitializer, &RadiusIsValid>& GetStreamingGroupRadius() const
	{
		return m_streamingGroupRadius;
	}

	bool SetStreamingGroupRadius(double radius)
	{
		if (!std::isfinite(radius))
		{
			return false;
		}
		m_streamingGroupRadius.m_value = radius;
		return true;
	}

	const CValidatedType<QuatTS_tpl<double>, &ValidatedQuatTSwDefaultInitializer, &QuatTSwIsValid>& GetTransform() const
	{
		return m_transform;
	}

	const SReplicatedOwnership& GetOwnership() const
	{
		return m_ownership;
	}

	EntityId GetOwnerId() const
	{
		return m_ownership.m_ownerId;
	}

	void SetOwnerId(EntityId ownerId)
	{
		m_ownership.m_ownerId = ownerId;
	}

	EItemOwnershipStatus GetOwnershipStatus() const
	{
		return m_ownership.m_status;
	}

	void SetOwnershipStatus(EItemOwnershipStatus status)
	{
		m_ownership.m_status = status;
	}

	CTimeValue GetOwnershipLastStatusChangeTime() const
	{
		return m_ownership.m_lastStatusChangeTime;
	}

	void SetOwnershipLastStatusChangeTime(CTimeValue time)
	{
		m_ownership.m_lastStatusChangeTime = time;
	}

	std::weak_ptr<IReplicationView> GetAuthoritativeHost() const
	{
		return m_pAuthoritativeHost;
	}

	void SetAuthoritativeHost(std::weak_ptr<IReplicationView> pAuthoritativeHost);
	bool HasAuthoritativeHost() const;

	const CCigBitSet<1024>& GetBoundViews() const
	{
		return m_boundViews;
	}

	void AddBoundViews(const CCigBitSet<1024>& views)
	{
		m_boundViews |= views;
	}

	void MaskBoundViews(const CCigBitSet<1024>& mask)
	{
		m_boundViews &= mask;
	}

	const CCigBitSet<1024>* GetFullyBoundServerViews() const
	{
		return m_pFullyBoundServerViews.get();
	}

	CCigBitSet<1024>* GetFullyBoundServerViews()
	{
		return m_pFullyBoundServerViews.get();
	}

	void ClearBoundToView(const SConnectionId connId);
	void SetBoundToView(const SConnectionId connId);
	bool TestBoundToView(const SConnectionId connId) const;
	bool IsBoundToAnyView() const;
	bool TestFullyBoundToServerView(const SConnectionId connId) const;
	bool IsFullyBoundToAnyServerView() const;

	uint32_t GetForceStreamedInRefCount() const
	{
		return m_forceStreamedInRefCount;
	}

	uint32_t IncrementForceStreamedInRefCount()
	{
		return static_cast<uint32_t>(_InterlockedIncrement(reinterpret_cast<volatile long*>(&m_forceStreamedInRefCount)));
	}

	uint32_t DecrementForceStreamedInRefCount()
	{
		CRY_ASSERT(m_forceStreamedInRefCount >= 1);
		return static_cast<uint32_t>(_InterlockedDecrement(reinterpret_cast<volatile long*>(&m_forceStreamedInRefCount)));
	}

	CSequenceNumber<uint32_t> GetCurrentSequenceNumber() const
	{
		return m_currentSeq;
	}

	const SSequenceInfo& GetPropertySequenceInfo(uint16_t propertyIndex) const
	{
		CRY_ASSERT(propertyIndex < kNumPropertyDirtyFlags);
		return m_propertiesSequenceInfo[propertyIndex];
	}

	const SSequenceInfo& GetVariableSequenceInfo(uint16_t variableIndex) const
	{
		return m_variablesSequenceInfo[variableIndex];
	}

	const CSerializedEntityLayout& GetLayout() const
	{
		return m_layout;
	}

	CSerializedEntityLayout& GetLayout()
	{
		return m_layout;
	}

	INetworkComponentPtr_NoSpawnChecks GetNetworkComponent() const
	{
		return m_pNetworkComponent;
	}

	void SetNetworkComponent(INetworkComponentPtr_NoSpawnChecks pNetworkComponent)
	{
		m_pNetworkComponent = pNetworkComponent;
	}

	IEntityPtr GetEntity() const
	{
		return m_pNetworkComponent ? m_pNetworkComponent->GetEntity() : IEntityPtr();
	}

	const SAutoStowPolicy* GetAutoStowPolicy() const
	{
		return m_pAutoStowPolicy ? &m_pAutoStowPolicy->m_policy : nullptr;
	}

	void UpdateAutoStowPolicy();
	bool SetAutoStowPolicy(const SAutoStowPolicy& stowPolicy, bool isLocalHostReplicant);

	bool WriteDeferredAutoStowPolicy()
	{
		if (m_pAutoStowPolicy != nullptr && m_pAutoStowPolicy->m_deferredWrite)
		{
			return WriteToAutoStowPolicy();
		}
		return false;
	}

	bool OnFullyStreamedOut(CTimeValue& expiryTime)
	{
		if (m_pAutoStowPolicy != nullptr && m_pAutoStowPolicy->m_policy.m_autoPolicy != SAutoStowPolicy::EPolicy::NONE)
		{
			expiryTime = gEnv->pTimer->GetAsyncTime() + m_pAutoStowPolicy->m_policy.m_delay;
			m_pAutoStowPolicy->m_lastExpiryTime = expiryTime;
			return true;
		}
		return false;
	}

	bool CheckAutoStowExpiryTime(CTimeValue queuedExpiryTime) const
	{
		return m_pAutoStowPolicy != nullptr && m_pAutoStowPolicy->m_lastExpiryTime == queuedExpiryTime;
	}

	const SNetEntitySignature& GetSignature() const
	{
		return m_signature;
	}

	void SetSignature(const SNetEntitySignature& signature)
	{
		m_signature = signature;
	}

	uint32_t GetEstimatedBindBytes(EHostType hostType) const
	{
		return m_estimatedBindBytes[hostType == EHostType::GameClient ? 1 : 0];
	}

	const std::vector<SNetworkBindParams::SComponentInfo>& GetComponents() const
	{
		return m_components;
	}

	const std::vector<uint32_t>& GetReplicatedTags() const
	{
		return m_replicatedTags;
	}

	uint16_t GetNumSerializedVariables() const
	{
		return m_layout.GetNumVariables();
	}

	uint32_t GetSerializedVariableByteSize(uint16_t variableIndex) const
	{
		return static_cast<uint32_t>(m_layout.GetVariable(variableIndex).m_buffer.size());
	}

	size_t GetAllocatedMemory() const
	{
		size_t totalBytes = sizeof(CReplicatedEntity);
		totalBytes += m_children.capacity() * sizeof(CigPODWeakPtr<CReplicatedEntity>);
		totalBytes += m_variablesSequenceInfo.capacity() * sizeof(SSequenceInfo);
		totalBytes += m_layout.GetAllocatedMemory();
		totalBytes += m_tokenOwnerQueues.capacity() * sizeof(eastl::fixed_vector<STokenHolder, 1, 1, eastl::allocator>);
		for (const eastl::fixed_vector<STokenHolder, 1, 1, eastl::allocator>& queue : m_tokenOwnerQueues)
		{
			if (queue.mpBegin != nullptr && queue.mpBegin != queue.mCapacityAllocator.mSecond.mpPoolBegin)
			{
				totalBytes += static_cast<size_t>(queue.capacity()) * sizeof(STokenHolder);
			}
		}
		if (m_pFullyBoundServerViews != nullptr)
		{
			totalBytes += sizeof(CCigBitSet<1024>);
		}
		if (m_pAutoStowPolicy != nullptr)
		{
			totalBytes += sizeof(SStowPolicyCache);
		}
		totalBytes += m_components.capacity() * sizeof(SNetworkBindParams::SComponentInfo);
		totalBytes += m_replicatedTags.capacity() * sizeof(uint32_t);
		return totalBytes;
	}

	int GetMetricsClassCategoryFlags() const
	{
		return m_metricsClassCategoryFlags;
	}

	CStarHashServiceHandle GetStarHashServiceHandle() const
	{
		return m_starHashServiceHandle;
	}

	void SetStarHashServiceHandle(CStarHashServiceHandle handle)
	{
		m_starHashServiceHandle = handle;
	}

	bool IsUniverseRoot() const
	{
		return m_entityId.m_value == static_cast<uint64_t>(-4);
	}

	bool IsReplicationRoot() const
	{
		return (static_cast<uint32_t>(m_flags) & 0x1800u) == 0x1000u;
	}

	bool IsZoneHost() const
	{
		return (static_cast<uint32_t>(m_flags) & 0x400u) != 0;
	}

	bool IsUnstreamable() const
	{
		return (static_cast<uint32_t>(m_flags) & ENTITY_FLAG_NOT_STREAMABLE) != 0;
	}

	bool IsIndependentlyStreamable() const
	{
		return (static_cast<uint32_t>(m_flags) & ENTITY_FLAG_INDEPENDENTLY_STREAMABLE) != 0;
	}

	void ResetIsIndependentlyStreamable()
	{
		ClearFlags(ENTITY_FLAG_INDEPENDENTLY_STREAMABLE);
	}

	bool IsPlayer() const
	{
		return m_pClass->m_itemType == EItemType::NOITEM_Player;
	}

	bool IsServerOnly() const
	{
		return (static_cast<uint32_t>(m_flags) & ENTITY_FLAG_SERVER_ONLY) != 0;
	}

	bool IsLocalEntity() const
	{
		return (static_cast<uint32_t>(m_flags) & ENTITY_FLAG_LOCAL_ONLY) != 0;
	}

	bool IsSpawned() const
	{
		return static_cast<bool>(m_pNetworkComponent);
	}

	bool IsForceStreamedOut() const
	{
		return (static_cast<uint32_t>(m_flags) & ENTITY_FLAG_FORCE_STREAM_OUT) != 0;
	}

	bool IsForceStreamedIn() const
	{
		return (static_cast<uint32_t>(m_flags) & ENTITY_FLAG_EDITOR_UNREMOVABLE) != 0
			|| HasModifier(EReplicatedEntityModifiers::ForceStreamIn)
			|| m_forceStreamedInRefCount != 0;
	}

	bool IsForceServerStreamedIn() const
	{
		return ((static_cast<uint32_t>(m_flags) & ENTITY_FLAG_EDITOR_UNREMOVABLE) != 0
			|| HasModifier(EReplicatedEntityModifiers::ForceStreamIn)
			|| m_forceStreamedInRefCount != 0)
			&& !IsRemoving();
	}

	bool HasForceStreamedInModifier() const
	{
		return HasModifier(EReplicatedEntityModifiers::ForceStreamIn);
	}

	bool IsForceStreamedInAndActive() const
	{
		return IsForceStreamedIn() && !IsRemoving();
	}

	void ClearForceStreamedFlags()
	{
		ClearModifier(EReplicatedEntityModifiers::ForceStreamIn);
		ClearFlags(ENTITY_FLAG_EDITOR_UNREMOVABLE | ENTITY_FLAG_FORCE_STREAM_OUT);
	}

	void ClearLocalBindTime()
	{
	}

	bool IsAuthorityRoot() const;

	bool IsStarHashable() const
	{
		if ((static_cast<uint32_t>(m_flags) & ENTITY_FLAG_FORCE_STREAM_OUT) != 0 && m_forceStreamedInRefCount == 0)
		{
			return false;
		}
		if (IsUnstreamable())
		{
			return true;
		}
		return (static_cast<uint32_t>(m_flags) & ENTITY_FLAG_EDITOR_UNREMOVABLE) == 0
			&& !HasModifier(EReplicatedEntityModifiers::ForceStreamIn)
			&& m_forceStreamedInRefCount == 0
			&& !IsIndependentlyStreamable()
			&& CanBeStreamingRoot()
			&& IsStreamingRoot();
	}

	bool IsStreamingRoot() const
	{
		return HasModifier(EReplicatedEntityModifiers::StreamingRoot);
	}

	void SetIsStreamingRoot()
	{
		SetModifier(EReplicatedEntityModifiers::StreamingRoot);
	}

	void ResetIsStreamingRoot()
	{
		ClearModifier(EReplicatedEntityModifiers::StreamingRoot);
	}

	bool IsStreamingGroupRoot() const
	{
		return IsStreamingRoot();
	}

	bool IsOrphanRoot() const
	{
		return HasModifier(EReplicatedEntityModifiers::OrphanRoot);
	}

	void SetIsOrphanRoot()
	{
		SetModifier(EReplicatedEntityModifiers::OrphanRoot);
	}

	void ResetIsOrphanRoot()
	{
		ClearModifier(EReplicatedEntityModifiers::OrphanRoot);
	}

	bool IsPotentialEviction() const
	{
		return HasModifier(EReplicatedEntityModifiers::PotentialEviction);
	}

	void SetIsPotentialEviction()
	{
		SetModifier(EReplicatedEntityModifiers::PotentialEviction);
	}

	void ResetIsPotentialEviction()
	{
		ClearModifier(EReplicatedEntityModifiers::PotentialEviction);
	}

	bool IsRemoving() const
	{
		return HasModifier(EReplicatedEntityModifiers::Removing);
	}

	void SetIsRemoving()
	{
		SetModifier(EReplicatedEntityModifiers::Removing);
	}

	bool IsMarkedForRemoval() const
	{
		return IsRemoving();
	}

	void SetMarkedForRemoval()
	{
		SetIsRemoving();
	}

	bool IsClientLayoutFinal() const
	{
		return HasModifier(EReplicatedEntityModifiers::LayoutClientFinal);
	}

	bool IsServerLayoutFinal() const
	{
		return HasModifier(EReplicatedEntityModifiers::LayoutServerFinal);
	}

	bool IsLayoutFinal() const
	{
		return HasModifier(EReplicatedEntityModifiers::LayoutClientFinal | EReplicatedEntityModifiers::LayoutServerFinal);
	}

	void MarkLayoutServerAndClientFinal()
	{
		SetModifier(EReplicatedEntityModifiers::LayoutClientFinal | EReplicatedEntityModifiers::LayoutServerFinal);
	}

	void ResetLayoutFinal()
	{
		ClearModifier(EReplicatedEntityModifiers::LayoutClientFinal | EReplicatedEntityModifiers::LayoutServerFinal);
	}

	bool IsLayoutChanged() const
	{
		return HasModifier(EReplicatedEntityModifiers::LayoutChanged);
	}

	bool IsQueuedPotentialViewBindChange() const
	{
		return HasModifier(EReplicatedEntityModifiers::HasPotentialViewBindChange);
	}

	void SetQueuedForPotentialAuthorityChange()
	{
		SetModifier(EReplicatedEntityModifiers::PotentialAuthorityChange);
	}

	bool HasObjectContainerComponent() const
	{
		return m_pClass->HasComponentFlag(SReplicatedEntityClass::EComponentFlags::ObjectContainer);
	}

	bool CanBeBuriedOrStowed() const
	{
		return !IsUnstreamable() && IsReplicationRoot();
	}

	bool IsGameSimulationBlocked() const
	{
		return HasModifier(EReplicatedEntityModifiers::SuspendedPlayer);
	}

	void SetGameSimulationBlocked(bool blocked)
	{
		if (blocked)
		{
			SetModifier(EReplicatedEntityModifiers::SuspendedPlayer);
		}
		else
		{
			ClearModifier(EReplicatedEntityModifiers::SuspendedPlayer);
		}
	}

	void SetParent(CigPODWeakPtr<CReplicatedEntity> pParent, bool suppressHierarchyValidation = false);

	void WriteUpdate(
		EHostType toHostType,
		uint16_t dirtyFlags,
		const CCigDynamicBitSet<128>& dirtyVars,
		const SParentAndTransform& parentAndTransform,
		CSerializedStreamWriter& writer) const;

	SReadUpdateReturn ReadUpdate(
		const SConnectionId& modifiedBy,
		SNetworkNodeId remoteNetworkNodeId,
		bool modifierHasAuthority,
		bool modifierIsReplicant,
		CSerializedStreamReader& reader);

	uint16_t UpdateParentChildRelation(
		const SConnectionId& modifiedBy,
		const SParentUpdateParams& parentUpdateParams,
		CReplicationModel* pModel);

	void WriteBind(
		EHostType toHostType,
		const SParentAndTransform& parentAndTransform,
		CSerializedStreamWriter& writer) const;

	void ChangeLayout(const SConnectionId& modifiedBy, CSerializedEntityLayout&& newLayout);

	ERecvLayoutChangeResult RecvLayoutChange(
		const SConnectionId& modifiedBy,
		EHostType sourceHostType,
		const SNetEntitySignature& signature,
		CSerializedEntityLayout&& layout);

	bool ValidateLayoutMismatch(const CSerializedEntityLayout& remoteLayout) const;

	void InitEntitySpawnParams(const SConnectionId& connectionId, SEntitySpawnParams& entitySpawnParams) const;

	void OnInitEntitySpawnParams(
		const CValidatedType<QuatTS_tpl<double>, &ValidatedQuatTSwDefaultInitializer, &QuatTSwIsValid>& transform,
		EntityId parentId,
		uint32_t parentAttachId,
		SEntitySpawnParams& entitySpawnParams) const;

	std::shared_ptr<IEntitySnapshot> CreateEntitySnapshot() const;

	void UpdateStarHash(CStarHashService* pStarHashService);
	void DestroyStarHash(CStarHashService* pStarHashService);

	void ForceStreamInEntity(
		CReplicationModel* pModel,
		CigPODWeakPtr<CReplicatedEntity> pOldParentRepEnt,
		bool forceStreamIn);

	CigResult<SRequestTokenSuccess, ERequestTokenFailure> RequestToken(
		const STokenRequestParams& requestParams,
		SNetworkNodeId requesterNodeId,
		bool requesterIsServer);

	CigResult<SReleaseTokenSuccess, SReleaseTokenFailure> ReleaseToken(
		uint16_t tokenId,
		SNetworkNodeId requesterNodeId);

	void GrantPlayerOwnedTokens(SNetworkNodeId playerNodeId);
	bool IsTokenOwner(uint16_t tokenId, SNetworkNodeId nodeId, bool hasAuthority) const;
	std::vector<uint16_t, TempAllocator<uint16_t>> GetDefaultOwnedTokens() const;
	void GetTokenOwners(uint16_t tokenId, std::vector<SNetworkNodeId, TempAllocator<SNetworkNodeId>>& outOwners) const;
	bool CanBeStreamingRoot() const;
	bool IsMoveable() const;
	bool ValidateRemoteMethodCall(const SRemoteMethodCall& remoteCall) const;

	void CacheDirtyStateFromGame(
		const SConnectionId& modifiedBy,
		uint16_t dirtyFlags,
		const CCigDynamicBitSet<64>& fromGameDirtyVariables);

	bool OverrideVariables(
		const SConnectionId& modifiedBy,
		const std::vector<uint16_t, TempAllocator<uint16_t>>& variableIndices,
		const std::vector<CSerializedBuffer, TempAllocator<CSerializedBuffer>>& variableData);

	void UpdateDirtyPropertySequenceNumbers(
		const SConnectionId& modifiedBy,
		uint16_t dirtyFlags,
		bool incrementSequence);

	SParentAndTransform CreateOverriddenParentAndTransform(const SConnectionId& connectionId) const;
	CryStackStringT<char, 512> FormatEntityInfoAsString() const;

	template <typename Functor>
	void ForEachChild(Functor&& functor)
	{
		for (const CigPODWeakPtr<CReplicatedEntity>& pChild : m_children)
		{
			if (pChild.IsValid())
			{
				functor(pChild);
			}
		}
	}

	template <typename Functor>
	void ForEachChild(Functor&& functor) const
	{
		for (const CigPODWeakPtr<CReplicatedEntity>& pChild : m_children)
		{
			if (pChild.IsValid())
			{
				functor(CigPODWeakPtr<const CReplicatedEntity>(pChild));
			}
		}
	}

	template <typename Functor>
	void ForEachChildRecursive(Functor&& functor)
	{
		for (const CigPODWeakPtr<CReplicatedEntity>& pChild : m_children)
		{
			if (pChild.IsValid())
			{
				if constexpr (std::is_same_v<std::invoke_result_t<Functor&, CigPODWeakPtr<CReplicatedEntity>>, bool>)
				{
					if (!functor(pChild))
					{
						continue;
					}
				}
				else
				{
					functor(pChild);
				}
				pChild->ForEachChildRecursive(functor);
			}
		}
	}

	template <typename Functor>
	void ForEachChildRecursive(Functor&& functor) const
	{
		for (const CigPODWeakPtr<CReplicatedEntity>& pChild : m_children)
		{
			if (pChild.IsValid())
			{
				const CigPODWeakPtr<const CReplicatedEntity> pConstChild(pChild);
				if constexpr (std::is_same_v<std::invoke_result_t<Functor&, CigPODWeakPtr<const CReplicatedEntity>>, bool>)
				{
					if (!functor(pConstChild))
					{
						continue;
					}
				}
				else
				{
					functor(pConstChild);
				}
				static_cast<const CReplicatedEntity*>(pConstChild.Get())->ForEachChildRecursive(functor);
			}
		}
	}

	template <typename Functor>
	void ForEachReplicationRootAncestor(Functor&& functor) const
	{
		CigPODWeakPtr<CReplicatedEntity> pCurrent = GetReplicationRoot();
		while (pCurrent.IsValid())
		{
			if constexpr (std::is_same_v<std::invoke_result_t<Functor&, CigPODWeakPtr<CReplicatedEntity>>, bool>)
			{
				if (!functor(pCurrent))
				{
					break;
				}
			}
			else
			{
				functor(pCurrent);
			}

			CigPODWeakPtr<CReplicatedEntity> pParent = pCurrent->GetParent();
			if (pParent.IsValid())
			{
				pCurrent = pParent->GetReplicationRoot();
			}
			else
			{
				pCurrent.Reset();
			}
		}
	}

	template <bool (CReplicatedEntity::*Predicate)() const, typename Functor>
	void ForEachUntil(Functor&& functor)
	{
		functor(CigPODWeakPtr<CReplicatedEntity>::make_from_this(this));
		for (const CigPODWeakPtr<CReplicatedEntity>& pChild : m_children)
		{
			if (pChild.IsValid() && !(pChild.Get()->*Predicate)())
			{
				pChild->ForEachUntil<Predicate>(functor);
			}
		}
	}

	template <bool (CReplicatedEntity::*Predicate)() const, typename Functor>
	void ForEachUntil(Functor&& functor) const
	{
		functor(CigPODWeakPtr<const CReplicatedEntity>::make_from_this(this));
		for (const CigPODWeakPtr<CReplicatedEntity>& pChild : m_children)
		{
			if (pChild.IsValid() && !(pChild.Get()->*Predicate)())
			{
				static_cast<const CReplicatedEntity*>(pChild.Get())->ForEachUntil<Predicate>(functor);
			}
		}
	}

private:
	friend class CEntityGraphService;

	template <typename TProperties, typename TParentAndTransform, typename TEntityFlags, typename TIsStreamingGroupRoot, typename TSerializer>
	static void SerializeUpdateProperties(
		TProperties& properties,
		TParentAndTransform& parentAndTransform,
		TEntityFlags& entityFlags,
		TIsStreamingGroupRoot& isStreamingGroupRoot,
		uint16_t dirtyFlags,
		TSerializer& serializer);

	CigPODWeakPtr<CReplicatedEntity> GetReplicationRootUnCached() const;
	bool WriteToAutoStowPolicy();
	void RemoveFromParent();
	void ReadBind(const SConnectionId& modifiedBy, CSerializedStreamReader& reader);
	bool CreateStowPolicyCache();

	EntityId m_entityId;
	EEntityFlags m_flags;
	TReplicatedEntityModifiers m_modifiers;
	std::atomic<uint16_t> m_territoryIndex;
	uint16_t m_toNetworkDirtyFlags;
	uint16_t m_toGameDirtyFlags;
	SReplicatedEntityLookupId m_lookupId;
	const SReplicatedEntityClass* m_pClass;
	CigPODWeakPtr<CReplicatedEntity> m_pReplicationRootCached;
	EntityId m_parentId;
	uint32_t m_parentAttachId;
	int m_childIndex;
	CigPODWeakPtr<CReplicatedEntity> m_pParent;
	std::vector<CigPODWeakPtr<CReplicatedEntity>> m_children;
	CIGCriticalSection m_childrenLock;
	int m_metricsClassCategoryFlags;
	CStarHashServiceHandle m_starHashServiceHandle;
	SStarHashEntry m_starHashEntry;
	CValidatedType<double, &ValidatedRadiusDefaultInitializer, &RadiusIsValid> m_streamingGroupRadius;
	CValidatedType<QuatTS_tpl<double>, &ValidatedQuatTSwDefaultInitializer, &QuatTSwIsValid> m_transform;
	SReplicatedOwnership m_ownership;
	std::weak_ptr<IReplicationView> m_pAuthoritativeHost;
	CCigBitSet<1024> m_boundViews;
	std::unique_ptr<CCigBitSet<1024>> m_pFullyBoundServerViews;
	uint32_t m_forceStreamedInRefCount;
	CSequenceNumber<uint32_t> m_currentSeq;
	std::vector<SSequenceInfo> m_variablesSequenceInfo;
	SSequenceInfo m_propertiesSequenceInfo[11];
	CSerializedEntityLayout m_layout;
	std::vector<eastl::fixed_vector<STokenHolder, 1, 1, eastl::allocator>> m_tokenOwnerQueues;
	INetworkComponentPtr_NoSpawnChecks m_pNetworkComponent;
	std::unique_ptr<SStowPolicyCache> m_pAutoStowPolicy;
	SNetEntitySignature m_signature;
	uint32_t m_estimatedBindBytes[2];
	std::vector<SNetworkBindParams::SComponentInfo> m_components;
	std::vector<uint32_t> m_replicatedTags;
	uint32_t m_entityClassCRC;
};
