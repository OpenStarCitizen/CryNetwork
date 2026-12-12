#include "StdAfx.h"
#include "ReplicatedEntity.h"

#include <intrin.h>
#include <new>

#include "CryCore/BitMask.h"
#include "CryEntitySystem/IEntityClass.h"
#include "CryEntitySystem/IEntityComponentSystem.h"
#include "CryEntitySystem/ITagDatabase.h"
#include "CryGame/IGameFramework.h"
#include "EntitySnapshot/EntitySnapshotBinary.h"
#include "NetCVars.h"
#include "Network.h"
#include "Replication/LayoutCompare.h"
#include "Replication/ReplicationModel.h"
#include "Replication/ReplicationView.h"
#include "Replication/Structs/SReplicatedEntityConfig.h"
#include "Serialized/BitStream.h"
#include "Serialized/SerializedMetaData.h"
#include "Serialized/SerializedSizeCalculator.h"
#include "Serialized/SerializedStreamReader.h"
#include "Serialized/SerializedStreamWriter.h"
#include "Serialized/SerializedTypeId.h"

namespace
{
constexpr uint32_t g_zoneAttachId = 1186995890u;
constexpr uint32_t g_attachId = 649247729u;
constexpr uint32_t g_interiorAttachId = static_cast<uint32_t>(-701171460);
constexpr uint32_t g_autoStowPolicyVarHash = 1483511505u;
constexpr uint32_t g_replicatedEntityHandleSnapshotHash = 0xF1424810u;
}

static const uint32_t g_replicatedEntityHandleSnapshotTypeId = SerializedGetTypeId<uint64_t>();
static const uint32_t g_autoStowPolicySnapshotTypeId = SerializedGetTypeId<SAutoStowPolicy>();
static CigPODWeakPtrObjectAllocator<CReplicatedEntity> g_replicatedEntityAllocator("CReplicatedEntity");

template <typename TProperties, typename TParentAndTransform, typename TEntityFlags, typename TIsStreamingGroupRoot, typename TSerializer>
void CReplicatedEntity::SerializeUpdateProperties(
	TProperties& properties,
	TParentAndTransform& parentAndTransform,
	TEntityFlags& entityFlags,
	TIsStreamingGroupRoot& isStreamingGroupRoot,
	uint16_t dirtyFlags,
	TSerializer& serializer)
{
	if ((dirtyFlags & eENDF_Flags) != 0)
	{
		if constexpr (TSerializer::isReading)
		{
			uint32_t rawFlags = 0;
			serializer.ReadVariableLengthInteger(rawFlags);
			entityFlags = static_cast<EEntityFlags>(rawFlags);
		}
		else
		{
			serializer.WriteVariableLengthInteger(static_cast<uint32_t>(entityFlags));
		}
	}

	if ((dirtyFlags & eENDF_Position) != 0)
	{
		SSerializedMetaData<Vec3_tpl<double>>::AcceptVisitor(serializer, "pos", parentAndTransform.m_transform.m_value.t);
	}

	if ((dirtyFlags & eENDF_Rotation) != 0)
	{
		SSerializedMetaData<Quat_tpl<double>>::VisitStruct(serializer, parentAndTransform.m_transform.m_value.q);
	}

	if ((dirtyFlags & eENDF_Scale) != 0)
	{
		if constexpr (TSerializer::isReading)
		{
			serializer.GetStream().Read(parentAndTransform.m_transform.m_value.s);
		}
		else
		{
			serializer.GetStream().Write(parentAndTransform.m_transform.m_value.s);
		}
	}

	if ((dirtyFlags & eENDF_IsStreamingGroupRoot) != 0)
	{
		if constexpr (TSerializer::isReading)
		{
			serializer.GetStream().Read(isStreamingGroupRoot);
		}
		else
		{
			serializer.GetStream().Write(isStreamingGroupRoot);
		}
	}

	if ((dirtyFlags & eENDF_StreamingGroupRadius) != 0)
	{
		if constexpr (TSerializer::isReading)
		{
			serializer.GetStream().Read(properties.m_streamingGroupRadius.m_value);
		}
		else
		{
			serializer.GetStream().Write(properties.m_streamingGroupRadius.m_value);
		}
	}

	if ((dirtyFlags & eENDF_Parent) != 0)
	{
		SSerializedMetaData<EntityId>::AcceptVisitor(serializer, "parentId", parentAndTransform.m_parentId);
		if constexpr (TSerializer::isReading)
		{
			serializer.GetStream().Read(parentAndTransform.m_parentAttachId);
		}
		else
		{
			serializer.GetStream().Write(parentAndTransform.m_parentAttachId);
		}
		CRY_ASSERT_MESSAGE(
			(parentAndTransform.m_parentId == INVALID_ENTITYID) == (parentAndTransform.m_parentAttachId == 0),
			"Replicated entities must have both parentId and parentAttachId or neither");
	}

	if ((dirtyFlags & eENDF_ReplicatedTags) != 0)
	{
		SerializedSerialize(serializer, "replicatedTags", properties.m_replicatedTags);
	}

	if ((dirtyFlags & eENDF_OwnerId) != 0)
	{
		SSerializedMetaData<EntityId>::AcceptVisitor(serializer, "ownership.ownerId", properties.m_ownership.m_ownerId);
	}

	if ((dirtyFlags & eENDF_OwnershipLastStatusChangeTime) != 0)
	{
		SSerializedMetaData<CTimeValue>::AcceptVisitor(serializer, "ownership.lastStatusChangeTime", properties.m_ownership.m_lastStatusChangeTime);
	}

	if ((dirtyFlags & eENDF_OwnershipStatus) != 0)
	{
		if constexpr (TSerializer::isReading)
		{
			uint8_t statusValue = 0;
			serializer.GetStream().Read(statusValue);
			properties.m_ownership.m_status = static_cast<EItemOwnershipStatus>(statusValue);
		}
		else
		{
			serializer.GetStream().Write(static_cast<uint8_t>(properties.m_ownership.m_status));
		}
	}
}

SReplicatedEntityBlockCreator::SReplicatedEntityBlockCreator(size_t count)
	: m_next(0)
{
	m_associatedAddresses.resize(count, nullptr);
	g_replicatedEntityAllocator.AllocateBatch(eastl::span<void*>(m_associatedAddresses.data(), m_associatedAddresses.size()));
}

SReplicatedEntityBlockCreator::~SReplicatedEntityBlockCreator()
{
	while (m_next < m_associatedAddresses.size())
	{
		g_replicatedEntityAllocator.DeallocateRawMemory(NextAddress());
	}
}

CigPODWeakPtr<CReplicatedEntity> SReplicatedEntityBlockCreator::CreateNext(
	SNetworkBindParams&& bindParams,
	const SConnectionId& createdBy,
	CSequenceNumber<uint32_t> initialSequence)
{
	void* pAddress = NextAddress();
	CReplicatedEntity* pRepEnt = new (pAddress) CReplicatedEntity(std::move(bindParams), createdBy, initialSequence);
	return CigPODWeakPtr<CReplicatedEntity>::make_from_this(pRepEnt);
}

void* SReplicatedEntityBlockCreator::NextAddress()
{
	const uint32_t index = static_cast<uint32_t>(_InterlockedExchangeAdd(reinterpret_cast<volatile long*>(&m_next), 1u));
	return m_associatedAddresses[index];
}

void CReplicatedEntity::operator delete(void* pToFree)
{
	g_replicatedEntityAllocator.DeallocateRawMemory(pToFree);
}

CReplicatedEntity::CReplicatedEntity(
	EntityId entityId,
	std::weak_ptr<IReplicationView> pAuthoritativeView,
	const SConnectionId& createdBy,
	CSerializedStreamReader& reader)
	: m_entityId(entityId)
	, m_flags(ENTITY_FLAG_NONE)
	, m_modifiers(0)
	, m_territoryIndex(0xFFFFu)
	, m_toNetworkDirtyFlags(0)
	, m_toGameDirtyFlags(0)
	, m_pClass(nullptr)
	, m_parentId(INVALID_ENTITYID)
	, m_parentAttachId(0)
	, m_childIndex(-1)
	, m_metricsClassCategoryFlags(0)
	, m_starHashServiceHandle(-1)
	, m_pAuthoritativeHost(std::move(pAuthoritativeView))
	, m_forceStreamedInRefCount(0)
	, m_currentSeq(0)
	, m_estimatedBindBytes{ 0, 0 }
	, m_entityClassCRC(0)
{
	ReadBind(createdBy, reader);
	m_pClass = &CReplicatedEntityClassRegistry::Get().LookupClassRecord(m_entityClassCRC);
	m_metricsClassCategoryFlags = CReplicatedEntityStreamingMetrics::GetClassCategoryFlags(this);
	m_pClass->IncrementInstanceCount();

	CRY_ASSERT((m_flags & ENTITY_FLAG_LOCAL_ONLY) == 0);
	CRY_ASSERT_MESSAGE(
		(m_parentId == INVALID_ENTITYID) == (m_parentAttachId == 0),
		"Replicated entities must have both parentId and parentAttachId or neither");
	CRY_ASSERT_MESSAGE(
		IsUniverseRoot() || (m_parentId != INVALID_ENTITYID),
		"Only the root replicated entity is allowed to not have a parent");

	if (IsReplicationRoot())
	{
		m_pReplicationRootCached = CigPODWeakPtr<CReplicatedEntity>::make_from_this(this);
	}

	if (IsUnstreamable() && !CNetwork::Get()->AllowAuthoritativeUnstreamables())
	{
		m_pAuthoritativeHost.reset();
	}
}

CReplicatedEntity::CReplicatedEntity(
	SNetworkBindParams&& bindParams,
	const SConnectionId& createdBy,
	CSequenceNumber<uint32_t> initialSequence)
	: m_entityId(bindParams.m_entityId)
	, m_flags(bindParams.m_properties.m_flags)
	, m_modifiers(0)
	, m_territoryIndex(0xFFFFu)
	, m_toNetworkDirtyFlags(0)
	, m_toGameDirtyFlags(0)
	, m_pClass(&CReplicatedEntityClassRegistry::Get().LookupClassRecord(bindParams.m_entityClassCRC))
	, m_parentId(bindParams.m_properties.m_parentId)
	, m_parentAttachId(bindParams.m_properties.m_parentAttachId)
	, m_childIndex(-1)
	, m_metricsClassCategoryFlags(0)
	, m_starHashServiceHandle(-1)
	, m_streamingGroupRadius(bindParams.m_properties.m_streamingGroupRadius)
	, m_transform(bindParams.m_properties.m_transform)
	, m_ownership(bindParams.m_properties.m_ownership)
	, m_forceStreamedInRefCount(0)
	, m_currentSeq(initialSequence)
	, m_layout(std::move(bindParams.m_layout))
	, m_estimatedBindBytes{ 0, 0 }
	, m_components(std::move(bindParams.m_components))
	, m_replicatedTags(std::move(bindParams.m_properties.m_replicatedTags))
	, m_entityClassCRC(bindParams.m_entityClassCRC)
{
	m_pClass->IncrementInstanceCount();
	m_metricsClassCategoryFlags = CReplicatedEntityStreamingMetrics::GetClassCategoryFlags(this);

	CRY_ASSERT((m_flags & ENTITY_FLAG_LOCAL_ONLY) == 0);

	if (bindParams.m_properties.m_bIsStreamingGroupRoot)
	{
		SetIsStreamingRoot();
	}

	if (IsReplicationRoot())
	{
		m_pReplicationRootCached = CigPODWeakPtr<CReplicatedEntity>::make_from_this(this);
		m_pFullyBoundServerViews = std::make_unique<CCigBitSet<1024>>();
	}

	const SSequenceInfo initialSeqInfo{ initialSequence, createdBy.m_indexAndSalt };
	for (uint16_t i = 0; i < kNumPropertyDirtyFlags; ++i)
	{
		m_propertiesSequenceInfo[i] = initialSeqInfo;
	}
	m_variablesSequenceInfo.resize(m_layout.GetNumVariables(), initialSeqInfo);

	if (CreateStowPolicyCache())
	{
		m_pAutoStowPolicy->ReadFromSerializedVariable(m_layout);
	}
}

CReplicatedEntity::~CReplicatedEntity()
{
	if (IsBoundToAnyView())
	{
		cigTrace(
			ESeverity::Error,
			{ ETraceTag::Team_Network, ETraceTag::Network, ETraceTag::Replication, ETraceTag::Entity },
			"Replicated Entity Bound on Destruction",
			"Replicated entities must be unbound from all view before destruction entityId=$$, lookupId={$$, $$}, className=\"$$\", classCrc=$$",
			cigTraceFld_entityId<cigTraceFldDef_EntityId>(m_entityId),
			m_lookupId.GetIndex(),
			m_lookupId.GetSalt(),
			cigTraceFld_text<cigTraceFldDef_Text>(m_pClass->GetName()),
			m_entityClassCRC);
	}

	if (m_starHashServiceHandle != -1)
	{
		cigTrace(
			ESeverity::Error,
			{ ETraceTag::Team_Network, ETraceTag::Network, ETraceTag::Replication, ETraceTag::Entity },
			"Replicated Entity in StarHash on Destruction",
			"Replicated entities must be unregistered from StarHash before destruction entityId=$$, lookupId={$$, $$}, className=\"$$\", classCrc=$$",
			cigTraceFld_entityId<cigTraceFldDef_EntityId>(m_entityId),
			m_lookupId.GetIndex(),
			m_lookupId.GetSalt(),
			cigTraceFld_text<cigTraceFldDef_Text>(m_pClass->GetName()),
			m_entityClassCRC);
	}

	m_pClass->DecrementInstanceCount();
	RemoveFromParent();

	{
		CIGCriticalSection::CScopedLock lock(m_childrenLock, CIG_FUNCTION_NAME);
		for (const CigPODWeakPtr<CReplicatedEntity>& pChild : m_children)
		{
			if (pChild.IsValid())
			{
				pChild->m_pParent.Reset();
				pChild->m_childIndex = -1;
			}
		}
	}

	m_pNetworkComponent = INetworkComponentPtr_NoSpawnChecks();
	m_tokenOwnerQueues.clear();
	m_variablesSequenceInfo.clear();
	m_children.clear();
	m_layout = CSerializedEntityLayout();
	m_replicatedTags.clear();
	m_components.clear();
}

StartupConfig::SAutoRegisterConfig<SReplicatedEntityConfig> g_AutoRegConfigSReplicatedEntityConfig;

bool CReplicatedEntity::IsAuthorityRoot() const
{
	static const bool zoneAttached = gEnv->pStartupConfig->GetConfig<SReplicatedEntityConfig>().enable_zone_attached_authority_roots.m_value != 0;
	return IsStreamingRoot() || (zoneAttached && m_parentAttachId == 1186995890u && IsReplicationRoot());
}

const char* CReplicatedEntity::GetName() const
{
	if (!m_pNetworkComponent)
	{
		return "<Entity Not Spawned>";
	}

	const IEntityPtr pEntity = m_pNetworkComponent->GetEntity();
	if (!pEntity)
	{
		return "<Entity Not Spawned>";
	}

	return pEntity->GetName();
}

const char* CReplicatedEntity::GetEntityClassName() const
{
	return m_pClass->m_className.c_str();
}

CigPODWeakPtr<const CReplicatedEntity> CReplicatedEntity::GetAuthorityRoot() const
{
	CigPODWeakPtr<const CReplicatedEntity> pCurrent = CigPODWeakPtr<const CReplicatedEntity>::make_from_this(this);
	while (pCurrent.IsValid())
	{
		if (pCurrent->IsAuthorityRoot())
		{
			return pCurrent;
		}

		if (pCurrent->IsReplicationRoot())
		{
			pCurrent = pCurrent->m_pParent;
		}
		else
		{
			pCurrent = pCurrent->GetReplicationRoot();
		}
	}

	return CigPODWeakPtr<const CReplicatedEntity>();
}

void CReplicatedEntity::SetAuthoritativeHost(std::weak_ptr<IReplicationView> pAuthoritativeHost)
{
	std::shared_ptr<IReplicationView> pNewHost = pAuthoritativeHost.lock();
	std::shared_ptr<IReplicationView> pOldHost = m_pAuthoritativeHost.lock();
	if (pOldHost != pNewHost)
	{
		cigTrace(
			ESeverity::Debug,
			{ ETraceTag::Team_Network, ETraceTag::Network, ETraceTag::Replication, ETraceTag::Entity },
			"Entity Authority Changed",
			"Entity authority changed - entityId=$$, lookupId={$$, $$}, className=\"$$\", classCrc=$$, old authoritativeHost:[$$], new authoritativeHost:[$$]",
			cigTraceFld_entityId<cigTraceFldDef_EntityId>(m_entityId),
			m_lookupId.GetIndex(),
			m_lookupId.GetSalt(),
			cigTraceFld_text<cigTraceFldDef_Text>(m_pClass->GetName()),
			m_entityClassCRC,
			pOldHost != nullptr ? pOldHost->GetName() : "NONE",
			pNewHost != nullptr ? pNewHost->GetName() : "NONE");

		m_pAuthoritativeHost = pNewHost;
	}
}

bool CReplicatedEntity::HasAuthoritativeHost() const
{
	std::shared_ptr<IReplicationView> pHost = m_pAuthoritativeHost.lock();
	if (pHost == nullptr)
	{
		return false;
	}

	return !pHost->IsDying();
}

CigPODWeakPtr<CReplicatedEntity> CReplicatedEntity::GetReplicationRootUnCached() const
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

	CigPODWeakPtr<const CReplicatedEntity> pCurrent = CigPODWeakPtr<const CReplicatedEntity>::make_from_this(this);
	while (pCurrent.IsValid())
	{
		if (pCurrent->IsReplicationRoot())
		{
			return CigPODWeakPtr<CReplicatedEntity>::ConstCast(pCurrent);
		}
		pCurrent = pCurrent->m_pParent;
	}

	return CigPODWeakPtr<CReplicatedEntity>();
}

void CReplicatedEntity::ClearBoundToView(const SConnectionId connId)
{
	CRY_ASSERT(connId.GetIndex() < m_boundViews.Size());
	m_boundViews.Reset(connId.GetIndex());
	if (m_pFullyBoundServerViews != nullptr)
	{
		m_pFullyBoundServerViews->Reset(connId.GetIndex());
	}
}

void CReplicatedEntity::SetBoundToView(const SConnectionId connId)
{
	CRY_ASSERT(connId.GetIndex() < m_boundViews.Size());
	m_boundViews.Set(connId.GetIndex());
}

bool CReplicatedEntity::TestBoundToView(const SConnectionId connId) const
{
	CRY_ASSERT(connId.GetIndex() < m_boundViews.Size());
	return m_boundViews.Test(connId.GetIndex());
}

bool CReplicatedEntity::IsBoundToAnyView() const
{
	for (size_t i = 0; i < 16; ++i)
	{
		if (m_boundViews.m_bitArray[i] != 0)
		{
			return true;
		}
	}
	return false;
}

bool CReplicatedEntity::TestFullyBoundToServerView(const SConnectionId connId) const
{
	if (m_pFullyBoundServerViews != nullptr)
	{
		CRY_ASSERT(connId.GetIndex() < m_pFullyBoundServerViews->Size());
		return m_pFullyBoundServerViews->Test(connId.GetIndex());
	}
	return false;
}

bool CReplicatedEntity::IsFullyBoundToAnyServerView() const
{
	if (m_pFullyBoundServerViews == nullptr)
	{
		return false;
	}

	for (size_t i = 0; i < 16; ++i)
	{
		if (m_pFullyBoundServerViews->m_bitArray[i] != 0)
		{
			return true;
		}
	}
	return false;
}

void CReplicatedEntity::UpdateAutoStowPolicy()
{
	if (m_pAutoStowPolicy != nullptr && IsReplicationRoot())
	{
		m_pAutoStowPolicy->ReadFromSerializedVariable(m_layout);
	}
}

bool CReplicatedEntity::SetAutoStowPolicy(const SAutoStowPolicy& stowPolicy, bool isLocalHostReplicant)
{
	if (!IsReplicationRoot() || !CreateStowPolicyCache())
	{
		return false;
	}

	m_pAutoStowPolicy->m_policy = stowPolicy;

	if (!HasModifier(EReplicatedEntityModifiers::LayoutClientFinal) && !HasModifier(EReplicatedEntityModifiers::LayoutServerFinal))
	{
		if (!isLocalHostReplicant || m_signature.m_clientLayoutHash == 0 || m_signature.m_serverLayoutHash == 0)
		{
			m_pAutoStowPolicy->m_deferredWrite = true;
			return false;
		}
	}

	return WriteToAutoStowPolicy();
}

bool CReplicatedEntity::WriteToAutoStowPolicy()
{
	const bool wrote = m_pAutoStowPolicy->WriteToSerializedVariable(m_layout);
	if (wrote)
	{
		const uint16_t varIndex = m_pAutoStowPolicy->m_index;
		++m_currentSeq;
		m_variablesSequenceInfo[varIndex].m_sequenceNumber = m_currentSeq;
		m_variablesSequenceInfo[varIndex].m_lastModifiedByIndexAndSalt = SConnectionId().m_indexAndSalt;
		m_layout.MarkVariableDirtyToNetwork(varIndex);

		cigTrace(
			ESeverity::Info,
			{ ETraceTag::Team_Network, ETraceTag::Network, ETraceTag::Replication, ETraceTag::Entity, static_cast<ETraceTag>(111) },
			"Auto Stow Policy Changed",
			"entityId=$$, lookupId={$$, $$}, className=\"$$\", classCrc=$$, policy=$$, delay=$$, nestedOverride=$$, overrideWhenAttached=$$, stowInventory=$$",
			cigTraceFld_entityId<cigTraceFldDef_EntityId>(m_entityId),
			m_lookupId.GetIndex(),
			m_lookupId.GetSalt(),
			cigTraceFld_text<cigTraceFldDef_Text>(m_pClass->GetName()),
			m_entityClassCRC,
			cigTraceFld_text<cigTraceFldDef_Text>(SSerializedMetaData<SAutoStowPolicy::EPolicy>::GetAsString(m_pAutoStowPolicy->m_policy.m_autoPolicy)),
			cig_trace::details::SField_float<cigTraceFldDef_Seconds>(static_cast<float>(m_pAutoStowPolicy->m_policy.m_delay.GetSecondsAsDouble())),
			cigTraceFld_text<cigTraceFldDef_Text>(SSerializedMetaData<SAutoStowPolicy::EOverride>::GetAsString(m_pAutoStowPolicy->m_policy.m_nestedOverride)),
			cig_trace::details::SField_boolean<cigTraceFldDef_Boolean>(m_pAutoStowPolicy->m_policy.m_overrideWhenAttached),
			cigTraceFld_inventoryId<cigTraceFldDef_InventoryId>(m_pAutoStowPolicy->m_policy.m_stowInventory));
	}

	m_pAutoStowPolicy->m_deferredWrite = false;
	return wrote;
}

void CReplicatedEntity::RemoveFromParent()
{
	if (!m_pParent.IsValid())
	{
		return;
	}

	CigPODWeakPtr<CReplicatedEntity> pParent = m_pParent;
	CIGCriticalSection::CScopedLock lock(pParent->m_childrenLock, CIG_FUNCTION_NAME);

	CRY_ASSERT((m_pParent->m_children.size() > static_cast<size_t>(m_childIndex)) && (m_pParent->m_children[m_childIndex] == CigPODWeakPtr<CReplicatedEntity>::make_from_this(this)));

	pParent->m_children.back()->m_childIndex = m_childIndex;
	if (static_cast<size_t>(m_childIndex) != pParent->m_children.size() - 1)
	{
		pParent->m_children[m_childIndex] = pParent->m_children.back();
	}
	pParent->m_children.pop_back();

	m_childIndex = -1;
	m_pParent.Reset();
	if (!IsReplicationRoot())
	{
		m_pReplicationRootCached.Reset();
	}
}

void CReplicatedEntity::SetParent(CigPODWeakPtr<CReplicatedEntity> pParent, bool suppressHierarchyValidation)
{
	if (m_pParent == pParent)
	{
		return;
	}

	if (!IsReplicationRoot() && m_pParent.IsValid())
	{
		CRY_ASSERT_MESSAGE(false, "Once set, only replication group roots can change parent");
		return;
	}

	RemoveFromParent();

	if (pParent.IsValid())
	{
		CIGCriticalSection::CScopedLock lock(pParent->m_childrenLock, CIG_FUNCTION_NAME);
		m_childIndex = static_cast<int>(pParent->m_children.size());
		pParent->m_children.push_back(CigPODWeakPtr<CReplicatedEntity>::make_from_this(this));
		m_pParent = pParent;
		if (!IsReplicationRoot())
		{
			m_pReplicationRootCached = pParent->m_pReplicationRootCached;
			CRY_ASSERT_MESSAGE(
				suppressHierarchyValidation || m_pReplicationRootCached.IsValid(),
				"Hierarchies should be built top down, i.e. parents, children, grandchildren, etc.");
		}
	}
}

void CReplicatedEntity::WriteUpdate(
	EHostType toHostType,
	uint16_t dirtyFlags,
	const CCigDynamicBitSet<128>& dirtyVars,
	const SParentAndTransform& parentAndTransform,
	CSerializedStreamWriter& writer) const
{
	writer.GetStream().Write(dirtyFlags);

	if ((dirtyFlags & ~static_cast<uint16_t>(eENDF_Variables)) != 0)
	{
		const EEntityFlags maskedEntityFlags = (toHostType == EHostType::Replicant)
			? m_flags
			: static_cast<EEntityFlags>(static_cast<uint32_t>(m_flags) & ~static_cast<uint32_t>(ENTITY_FLAG_EDITOR_UNREMOVABLE));
		const bool isStreamingGroupRoot = IsStreamingRoot();
		SerializeUpdateProperties(
			*this,
			parentAndTransform,
			maskedEntityFlags,
			isStreamingGroupRoot,
			dirtyFlags,
			writer);
	}

	if ((dirtyFlags & eENDF_Variables) != 0)
	{
		int prevVarIndex = -1;
		const uint16_t maxVariables = (toHostType == EHostType::GameClient)
			? m_layout.GetMaxNumClientVariables()
			: m_layout.GetNumVariables();

		const uint32_t bitSetSize = dirtyVars.Size();
		for (uint32_t varIndex = dirtyVars.FindFirstSet(0); varIndex != bitSetSize && static_cast<uint16_t>(varIndex) < maxVariables; varIndex = dirtyVars.FindFirstSet(varIndex + 1))
		{
			const CSerializedEntityLayout::SVariable& variable = m_layout.GetVariable(static_cast<uint16_t>(varIndex));
			if (toHostType != EHostType::GameClient || variable.ShouldSendToGameClient())
			{
				const uint16_t delta = static_cast<uint16_t>(static_cast<int>(varIndex) - prevVarIndex);
				writer.WriteVariableLengthInteger(delta);

				const uint32_t size = static_cast<uint32_t>(variable.m_buffer.size());
				CRY_ASSERT_MESSAGE(
					(size > 0) || !(CNetCVars::Get().net_assert_zero_bit_serialized_variables & 1),
					"Zero bit serialized variable WRITE. Please assign to Network team.");
				writer.WriteVariableLengthInteger(size);
				writer.WriteBytes(variable.m_buffer.data(), size);
				prevVarIndex = static_cast<int>(varIndex);
			}
		}

		writer.WriteVariableLengthInteger(static_cast<uint16_t>(0));
	}
}

CReplicatedEntity::SReadUpdateReturn CReplicatedEntity::ReadUpdate(
	const SConnectionId& modifiedBy,
	SNetworkNodeId remoteNetworkNodeId,
	bool modifierHasAuthority,
	bool modifierIsReplicant,
	CSerializedStreamReader& reader)
{
	SReadUpdateReturn result;
	++m_currentSeq;

	uint16_t dirtyFlags = 0;
	reader.GetStream().Read(dirtyFlags);
	CRY_ASSERT_MESSAGE(dirtyFlags != 0, "Received update with no dirty flags");

	if ((dirtyFlags & ~static_cast<uint16_t>(eENDF_Variables)) != 0)
	{
		if (modifierIsReplicant || modifierHasAuthority)
		{
			if ((dirtyFlags & eENDF_ParentAndTransform) != 0)
			{
				result.m_parentAndTransform.m_parentId = m_parentId;
				result.m_parentAndTransform.m_parentAttachId = m_parentAttachId;
				result.m_parentAndTransform.m_transform = m_transform;
			}

			EEntityFlags updatedFlags = m_flags;
			bool isStreamingGroupRoot = IsStreamingRoot();
			SerializeUpdateProperties(
				*this,
				result.m_parentAndTransform,
				updatedFlags,
				isStreamingGroupRoot,
				dirtyFlags,
				reader);

			m_flags = updatedFlags;
			if (isStreamingGroupRoot)
			{
				SetIsStreamingRoot();
			}
			else
			{
				ResetIsStreamingRoot();
			}

			const uint16_t nonTransformDirtyFlags = static_cast<uint16_t>(dirtyFlags & ~static_cast<uint16_t>(eENDF_ParentAndTransform));
			if ((nonTransformDirtyFlags & ~static_cast<uint16_t>(eENDF_Variables)) != 0)
			{
				UpdateDirtyPropertySequenceNumbers(modifiedBy, nonTransformDirtyFlags, false);
			}

			result.m_validatedDirtyFlags |= static_cast<uint16_t>(dirtyFlags & ~static_cast<uint16_t>(eENDF_Variables));
		}
		else
		{
			struct SDummyProperties
			{
				CValidatedType<double, &ValidatedRadiusDefaultInitializer, &RadiusIsValid> m_streamingGroupRadius;
				std::vector<uint32_t> m_replicatedTags;
				SReplicatedOwnership m_ownership;
			};

			SDummyProperties dummyProperties;
			SParentAndTransform dummyParentAndTransform;
			EEntityFlags dummyFlags = ENTITY_FLAG_NONE;
			bool dummyIsStreamingGroupRoot = false;
			SerializeUpdateProperties(
				dummyProperties,
				dummyParentAndTransform,
				dummyFlags,
				dummyIsStreamingGroupRoot,
				dirtyFlags,
				reader);
		}
	}

	if ((dirtyFlags & eENDF_Variables) != 0)
	{
		uint16_t varIndex = 0xFFFFu;
		uint16_t delta = 0;
		reader.ReadVariableLengthInteger(delta);

		while (delta != 0)
		{
			varIndex = static_cast<uint16_t>(varIndex + delta);
			if (varIndex >= m_layout.GetNumVariables())
			{
				CryFatalError(
					"%s Invalid variable index %u out of %llu during de-serialization ",
					"CReplicatedEntity::ReadUpdate",
					static_cast<uint32_t>(varIndex),
					static_cast<uint64_t>(m_layout.GetNumVariables()));
			}

			uint32_t size = 0;
			reader.ReadVariableLengthInteger(size);
			CRY_ASSERT_MESSAGE(
				(size > 0) || !(CNetCVars::Get().net_assert_zero_bit_serialized_variables & 2),
				"Zero bit serialized variable READ. Please assign to Network team.");

			CSerializedEntityLayout::SVariable& variable = m_layout.GetVariable(varIndex);
			const bool canWriteVariable = modifierIsReplicant
				|| ((variable.m_tokenId == 0xFFFFu) ? modifierHasAuthority : IsTokenOwner(variable.m_tokenId, remoteNetworkNodeId, modifierHasAuthority));

			if (canWriteVariable)
			{
				variable.m_buffer.resize(size);
				reader.ReadBytes(variable.m_buffer.data(), size);
				const uint32_t newCrc = variable.m_buffer.get_crc32();
				if (variable.m_cachedCrc != newCrc)
				{
					variable.m_cachedCrc = newCrc;
					m_variablesSequenceInfo[varIndex].m_sequenceNumber = m_currentSeq;
					m_variablesSequenceInfo[varIndex].m_lastModifiedByIndexAndSalt = modifiedBy.m_indexAndSalt;
					m_layout.MarkVariableDirtyToNetwork(varIndex);
					m_layout.MarkVariableDirtyToGame(varIndex);
					result.m_validatedDirtyFlags |= eENDF_Variables;
				}
			}
			else
			{
				CBitStream& stream = reader.GetStream();
				CRY_ASSERT_MESSAGE((stream.GetBitPos() % 8) == 0, "Stream data pointer is not aligned to a byte boundary");
				stream.SetBitPos(stream.GetBitPos() + static_cast<size_t>(size) * 8);
			}

			reader.ReadVariableLengthInteger(delta);
		}

		if ((result.m_validatedDirtyFlags & eENDF_Variables) != 0 && m_pAutoStowPolicy != nullptr)
		{
			m_pAutoStowPolicy->ReadFromSerializedVariable(m_layout);
		}
	}

	if (result.m_validatedDirtyFlags == 0)
	{
		--m_currentSeq;
	}

	return result;
}

uint16_t CReplicatedEntity::UpdateParentChildRelation(
	const SConnectionId& modifiedBy,
	const SParentUpdateParams& parentUpdateParams,
	CReplicationModel* pModel)
{
	CRY_ASSERT(CryGetCurrentThreadId() == CNetwork::Get()->GetThreadId());

	uint16_t dirtyFlags = parentUpdateParams.m_dirtyFlags;
	const SParentAndTransform* pParentAndTransform = parentUpdateParams.m_parentAndTransform;

	if ((dirtyFlags & eENDF_Parent) != 0)
	{
		if (IsRemoving())
		{
			return static_cast<uint16_t>(dirtyFlags & ~static_cast<uint16_t>(eENDF_ParentAndTransform));
		}

		if (parentUpdateParams.m_pParentRepEnt == m_pParent && pParentAndTransform->m_parentAttachId == m_parentAttachId)
		{
			dirtyFlags &= ~static_cast<uint16_t>(eENDF_Parent);
		}

		if (IsUniverseRoot())
		{
			CRY_ASSERT_MESSAGE(false, "Can't reparent the universe root");
			return static_cast<uint16_t>(dirtyFlags & ~static_cast<uint16_t>(eENDF_ParentAndTransform));
		}

		if (!parentUpdateParams.m_pParentRepEnt.IsValid() || parentUpdateParams.m_pParentRepEnt->IsRemoving())
		{
			CRY_ASSERT_MESSAGE(false, "Only the universe root is allowed to not have a parent");
			return static_cast<uint16_t>(dirtyFlags & ~static_cast<uint16_t>(eENDF_ParentAndTransform));
		}

		if (parentUpdateParams.m_pParentRepEnt == CigPODWeakPtr<CReplicatedEntity>::make_from_this(this))
		{
			CRY_ASSERT_MESSAGE(false, "Can't reparent an entity to itself");
			return static_cast<uint16_t>(dirtyFlags & ~static_cast<uint16_t>(eENDF_ParentAndTransform));
		}

		if (IsUnstreamable())
		{
			CRY_ASSERT_MESSAGE(false, "Can't reparent unstreamable entities");
			return static_cast<uint16_t>(dirtyFlags & ~static_cast<uint16_t>(eENDF_ParentAndTransform));
		}

		if (!IsReplicationRoot())
		{
			CRY_ASSERT_MESSAGE(false, "Only replication roots can be reparented");
			return static_cast<uint16_t>(dirtyFlags & ~static_cast<uint16_t>(eENDF_ParentAndTransform));
		}
	}

	const CigPODWeakPtr<CReplicatedEntity> pPreviousParent = m_pParent;
	bool parentUpdated = false;

	if ((dirtyFlags & eENDF_Parent) != 0)
	{
		m_parentId = parentUpdateParams.m_pParentRepEnt->GetEntityId();
		m_parentAttachId = pParentAndTransform->m_parentAttachId;
		SetParent(parentUpdateParams.m_pParentRepEnt, false);

		if (IsStreamingRoot() && !CanBeStreamingRoot())
		{
			cigTrace(
				ESeverity::Warning,
				{ ETraceTag::Team_Network, ETraceTag::Network, ETraceTag::Replication, ETraceTag::Entity },
				"Invalid Streaming Group Root",
				"Entity marked as streaming group root despite not meeting the criteria to be a streaming group root. Correcting... StreamingRootFlagRaised[$$], entityId=$$, lookupId={$$, $$}, className=\"$$\", classCrc=$$",
				(dirtyFlags & eENDF_IsStreamingGroupRoot) != 0 ? "true" : "false",
				cigTraceFld_entityId<cigTraceFldDef_EntityId>(m_entityId),
				m_lookupId.GetIndex(),
				m_lookupId.GetSalt(),
				cigTraceFld_text<cigTraceFldDef_Text>(m_pClass->GetName()),
				m_entityClassCRC);

			ResetIsStreamingRoot();
			dirtyFlags |= eENDF_IsStreamingGroupRoot;
		}

		if (CanBeStreamingRoot())
		{
			SetIsStreamingRoot();
			dirtyFlags |= eENDF_IsStreamingGroupRoot;
		}

		parentUpdated = true;
	}

	if ((dirtyFlags & (eENDF_Position | eENDF_Rotation | eENDF_Scale)) != 0)
	{
		m_transform = pParentAndTransform->m_transform;
		parentUpdated = true;
	}

	if (parentUpdated)
	{
		UpdateStarHash(pModel->GetStarHashService());
		if ((HasForceStreamedInModifier() || m_forceStreamedInRefCount != 0) && pPreviousParent != m_pParent)
		{
			ForceStreamInEntity(pModel, pPreviousParent, true);
		}
	}

	if (parentUpdateParams.m_updateDirtyPropertySequenceNumbers)
	{
		UpdateDirtyPropertySequenceNumbers(modifiedBy, dirtyFlags, false);
	}

	return dirtyFlags;
}

void CReplicatedEntity::WriteBind(
	EHostType toHostType,
	const SParentAndTransform& parentAndTransform,
	CSerializedStreamWriter& writer) const
{
	CRY_ASSERT(toHostType != EHostType::Replicant);

	CBitStream& stream = writer.GetStream();
	const size_t startBitPos = stream.GetBitPos();

	const uint32_t layoutHash = m_signature.ExtractLayoutHashForHostType(toHostType);
	stream.Write(layoutHash);

	const bool isLayoutFinal = (toHostType == EHostType::GameClient) ? IsClientLayoutFinal() : IsServerLayoutFinal();
	stream.Write(isLayoutFinal);

	stream.Write(m_entityClassCRC);

	writer.WriteVariableLengthInteger(m_components.size());
	for (const SNetworkBindParams::SComponentInfo& compInfo : m_components)
	{
		SSerializedMetaData<SNetworkBindParams::SComponentInfo>::VisitStruct(writer, compInfo);
	}

	const EEntityFlags maskedEntityFlags = static_cast<EEntityFlags>(
		static_cast<uint32_t>(m_flags) & ~static_cast<uint32_t>(ENTITY_FLAG_EDITOR_UNREMOVABLE));
	const bool isStreamingGroupRoot = IsStreamingRoot();
	SerializeUpdateProperties(
		*this,
		parentAndTransform,
		maskedEntityFlags,
		isStreamingGroupRoot,
		eENDF_All,
		writer);

	const uint16_t maxVariables = (toHostType == EHostType::GameClient)
		? m_layout.GetMaxNumClientVariables()
		: m_layout.GetNumVariables();
	writer.WriteVariableLengthInteger(maxVariables);

	uint32_t writtenCount = 0;
	const CCigDynamicBitSet<64>& everDirtyList = m_layout.GetEverDirtyList();
	const uint32_t bitSetSize = everDirtyList.Size();
	for (uint32_t varIndex = everDirtyList.FindFirstSet(0); varIndex != bitSetSize && varIndex < maxVariables; varIndex = everDirtyList.FindFirstSet(varIndex + 1))
	{
		const CSerializedEntityLayout::SVariable& variable = m_layout.GetVariable(static_cast<uint16_t>(varIndex));
		const uint32_t size = static_cast<uint32_t>(variable.m_buffer.size());
		if (size != 0 && (toHostType != EHostType::GameClient || variable.ShouldSendToGameClient()))
		{
			writer.WriteVariableLengthInteger(size);
			stream.Write(variable.m_nameHash);
			stream.Write(variable.m_typeId);
			writer.WriteBytes(variable.m_buffer.data(), size);
			++writtenCount;
		}
	}

	if (writtenCount < maxVariables)
	{
		writer.WriteVariableLengthInteger(static_cast<uint32_t>(0));
	}

	const size_t endBitPos = stream.GetBitPos();
	const uint32_t totalBytes = static_cast<uint32_t>((endBitPos - startBitPos + 7) >> 3);
	const_cast<CReplicatedEntity*>(this)->m_estimatedBindBytes[toHostType == EHostType::GameClient ? 1 : 0] = totalBytes;
}

void CReplicatedEntity::ReadBind(const SConnectionId& modifiedBy, CSerializedStreamReader& reader)
{
	CBitStream& stream = reader.GetStream();

	uint32_t layoutHash = 0;
	stream.Read(layoutHash);
	m_signature.m_clientLayoutHash = layoutHash;
	m_signature.m_serverLayoutHash = layoutHash;

	bool isLayoutFinal = false;
	stream.Read(isLayoutFinal);
	if (isLayoutFinal)
	{
		MarkLayoutServerAndClientFinal();
	}
	else
	{
		ResetLayoutFinal();
	}

	stream.Read(m_entityClassCRC);
	SerializedSerialize(reader, "components", m_components);

	EEntityFlags readFlags = ENTITY_FLAG_NONE;
	bool isStreamingGroupRoot = IsStreamingRoot();
	SParentAndTransform readParentAndTransform;
	readParentAndTransform.m_transform = m_transform;
	readParentAndTransform.m_parentId = m_parentId;
	readParentAndTransform.m_parentAttachId = m_parentAttachId;

	SerializeUpdateProperties(
		*this,
		readParentAndTransform,
		readFlags,
		isStreamingGroupRoot,
		eENDF_AllProperties,
		reader);

	m_flags = readFlags;
	m_transform = readParentAndTransform.m_transform;
	m_parentId = readParentAndTransform.m_parentId;
	m_parentAttachId = readParentAndTransform.m_parentAttachId;

	if (isStreamingGroupRoot)
	{
		SetIsStreamingRoot();
	}
	else
	{
		ResetIsStreamingRoot();
	}

	const SSequenceInfo initialSeqInfo{ m_currentSeq, modifiedBy.m_indexAndSalt };
	for (uint16_t i = 0; i < kNumPropertyDirtyFlags; ++i)
	{
		m_propertiesSequenceInfo[i] = initialSeqInfo;
	}

	uint16_t numVariables = 0;
	reader.ReadVariableLengthInteger(numVariables);

	m_layout = CSerializedEntityLayout(0, 0, numVariables);

	for (uint16_t varIndex = 0; varIndex < numVariables; ++varIndex)
	{
		uint32_t size = 0;
		reader.ReadVariableLengthInteger(size);
		if (size == 0)
		{
			break;
		}

		uint32_t nameHash = 0;
		uint32_t typeId = 0;
		stream.Read(nameHash);
		stream.Read(typeId);

		CSerializedEntityLayout::SVariable& variable = m_layout.AddVariable(
			nameHash,
			typeId,
			0xFFFFu,
			ESerializedVariableFilterFlags::eSVF_None,
			size,
			true);
		reader.ReadBytes(variable.m_buffer.data(), size);
		variable.m_cachedCrc = variable.m_buffer.get_crc32();
	}

	m_variablesSequenceInfo.resize(m_layout.GetNumVariables(), initialSeqInfo);
	if (CreateStowPolicyCache())
	{
		m_pAutoStowPolicy->ReadFromSerializedVariable(m_layout);
	}
}

void CReplicatedEntity::ChangeLayout(const SConnectionId& modifiedBy, CSerializedEntityLayout&& newLayout)
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

	m_tokenOwnerQueues.clear();
	m_tokenOwnerQueues.resize(newLayout.GetNumTokens());

	++m_currentSeq;

	std::unordered_map<uint32_t, uint16_t, std::hash<uint32_t>, std::equal_to<uint32_t>, TempAllocator<std::pair<const uint32_t, uint16_t>>> oldVarIndexByNameHash;
	oldVarIndexByNameHash.reserve(m_layout.GetNumVariables());
	for (uint16_t oldIdx = 0; oldIdx < m_layout.GetNumVariables(); ++oldIdx)
	{
		oldVarIndexByNameHash.emplace(m_layout.GetVariable(oldIdx).m_nameHash, oldIdx);
	}

	std::vector<SSequenceInfo> newVariablesSequenceInfo(newLayout.GetNumVariables(), SSequenceInfo{ m_currentSeq, modifiedBy.m_indexAndSalt });

	for (uint16_t newIdx = 0; newIdx < newLayout.GetNumVariables(); ++newIdx)
	{
		CSerializedEntityLayout::SVariable& newVar = newLayout.GetVariable(newIdx);
		const std::unordered_map<uint32_t, uint16_t, std::hash<uint32_t>, std::equal_to<uint32_t>, TempAllocator<std::pair<const uint32_t, uint16_t>>>::const_iterator it = oldVarIndexByNameHash.find(newVar.m_nameHash);
		if (it != oldVarIndexByNameHash.end())
		{
			const uint16_t oldIdx = it->second;
			CSerializedEntityLayout::SVariable& oldVar = m_layout.GetVariable(oldIdx);

			if ((oldVar.m_filterFlags & ESerializedVariableFilterFlags::eSVF_Dirty) != 0)
			{
				newVar.m_filterFlags = static_cast<ESerializedVariableFilterFlags>(newVar.m_filterFlags | ESerializedVariableFilterFlags::eSVF_Dirty);
			}

			if (newVar.m_buffer.size() == 0 && oldVar.m_buffer.size() != 0 && newVar.m_typeId == oldVar.m_typeId)
			{
				newVar.m_buffer.swap(oldVar.m_buffer);
				newVar.m_cachedCrc = oldVar.m_cachedCrc;
				newVariablesSequenceInfo[newIdx] = m_variablesSequenceInfo[oldIdx];

				if (m_layout.GetEverDirtyList().Test(oldIdx))
				{
					newLayout.GetEverDirtyList().Set(newIdx);
				}

				if (m_layout.GetDirtyToGameList().Test(oldIdx))
				{
					newLayout.GetDirtyToGameList().Set(newIdx);
					newLayout.GetEverDirtyList().Set(newIdx);
				}

				if (m_layout.GetDirtyToNetworkList().Test(oldIdx))
				{
					newLayout.MarkVariableDirtyToNetwork(newIdx);
				}

				continue;
			}
		}

		if (newVar.m_buffer.size() != 0)
		{
			newVariablesSequenceInfo[newIdx] = SSequenceInfo{ m_currentSeq, modifiedBy.m_indexAndSalt };
		}
	}

	m_layout = std::move(newLayout);
	m_variablesSequenceInfo = std::move(newVariablesSequenceInfo);

	if (m_pAutoStowPolicy != nullptr)
	{
		if (!m_pAutoStowPolicy->UpdateIndex(m_layout))
		{
			m_pAutoStowPolicy.reset();
		}
	}
	else
	{
		CreateStowPolicyCache();
	}

	SetModifier(EReplicatedEntityModifiers::LayoutChanged);
}

ERecvLayoutChangeResult CReplicatedEntity::RecvLayoutChange(
	const SConnectionId& modifiedBy,
	EHostType sourceHostType,
	const SNetEntitySignature& signature,
	CSerializedEntityLayout&& layout)
{
	const uint32_t incomingHash = signature.ExtractLayoutHashForHostType(sourceHostType);
	const uint32_t currentHash = m_signature.ExtractLayoutHashForHostType(sourceHostType);
	const uint16_t finalFlags = (sourceHostType == EHostType::GameClient)
		? EReplicatedEntityModifiers::LayoutClientFinal
		: (EReplicatedEntityModifiers::LayoutClientFinal | EReplicatedEntityModifiers::LayoutServerFinal);

	if (incomingHash == currentHash)
	{
		SetModifier(finalFlags);
		return ERecvLayoutChangeResult::OkUnchanged;
	}

	const bool alreadyFinal = (sourceHostType == EHostType::GameClient) ? IsClientLayoutFinal() : IsServerLayoutFinal();
	if (alreadyFinal)
	{
		return ERecvLayoutChangeResult::ErrorLayoutLocked;
	}

	ChangeLayout(modifiedBy, std::move(layout));
	m_signature = signature;
	SetModifier(finalFlags);

	cigTrace(
		ESeverity::Debug,
		{ ETraceTag::Team_Network, ETraceTag::Network, ETraceTag::Replication, ETraceTag::Entity },
		"Recv Change Layout",
		"entityId=$$, lookupId={$$, $$}, className=\"$$\", classCrc=$$, numToks=$$, numRMs=$$, numVars=$$, serverLayout=$$, clientLayout=$$",
		cigTraceFld_entityId<cigTraceFldDef_EntityId>(m_entityId),
		m_lookupId.GetIndex(),
		m_lookupId.GetSalt(),
		cigTraceFld_text<cigTraceFldDef_Text>(m_pClass->GetName()),
		m_entityClassCRC,
		m_layout.GetNumTokens(),
		m_layout.GetNumRemoteMethods(),
		m_layout.GetNumVariables(),
		m_signature.m_serverLayoutHash,
		m_signature.m_clientLayoutHash);

	return ERecvLayoutChangeResult::OkUpdated;
}

bool CReplicatedEntity::ValidateLayoutMismatch(const CSerializedEntityLayout& remoteLayout) const
{
	SLayoutMismatch mismatchInfo = LayoutCompare(remoteLayout, m_layout, m_signature.m_serverLayoutHash, m_pNetworkComponent);
	if (mismatchInfo.m_tokenMismatchCount == 0
		&& mismatchInfo.m_variableMismatchCount == 0
		&& mismatchInfo.m_methodMismatchCount == 0
		&& !mismatchInfo.m_signatureMismatch)
	{
		return false;
	}

	if (mismatchInfo.m_contentList.mContent.empty())
	{
		CRY_ASSERT_MESSAGE(false, "No mismatches found - something went wrong");
		mismatchInfo.m_contentList.AddContent("No mismatches found - something went wrong");
	}

	const ESeverity severity = (CNetCVars::Get().net_debug_critical_on_invalid_layout != 0) ? ESeverity::Critical : ESeverity::Error;
	cigTrace(
		severity,
		{ ETraceTag::Team_Network, ETraceTag::Network, ETraceTag::Replication, static_cast<ETraceTag>(129), static_cast<ETraceTag>(135), static_cast<ETraceTag>(52) },
		"Invalid Layout",
		"Detected an invalid layout for $$($$). These often happen due to conditional variable registration during spawning. Check content list for additional information. SignatureMismatch[$$] TokenMismatches[$$] VariableMismatches[$$] MethodMismatches[$$]",
		m_entityId,
		m_pClass->GetName(),
		cig_trace::details::SField_boolean<cigTraceFldDef_Boolean>(mismatchInfo.m_signatureMismatch),
		cig_trace::details::SField_ulong<cigTraceFldDef_UInt>(mismatchInfo.m_tokenMismatchCount),
		cig_trace::details::SField_ulong<cigTraceFldDef_UInt>(mismatchInfo.m_variableMismatchCount),
		cig_trace::details::SField_ulong<cigTraceFldDef_UInt>(mismatchInfo.m_methodMismatchCount),
		mismatchInfo.m_contentList);

	return true;
}

SNetEntitySignature::SNetEntitySignature(const CSerializedEntityLayout& layout)
{
	uint32_t clientHash = 2166136261u;

	const CSerializedEntityLayout::SToken* pTokens = layout.m_pTokens;
	const CSerializedEntityLayout::SToken* pTokensEnd = pTokens + layout.m_tokensSize;
	for (; pTokens != pTokensEnd; ++pTokens)
	{
		clientHash = 16777619u * (pTokens->m_nameHash ^ clientHash);
		clientHash = 16777619u * (pTokens->m_maxOwners ^ clientHash);
		clientHash = 16777619u * (static_cast<uint32_t>(pTokens->m_preferredOwner) ^ clientHash);
		clientHash = 16777619u * (static_cast<uint32_t>(pTokens->m_isServerOnly) ^ clientHash);
	}

	const CSerializedEntityLayout::SRemoteMethod* pMethods = layout.m_pRemoteMethods;
	const CSerializedEntityLayout::SRemoteMethod* pMethodsEnd = pMethods + layout.m_remoteMethodsSize;
	for (; pMethods != pMethodsEnd; ++pMethods)
	{
		clientHash = 16777619u * (pMethods->m_nameHash ^ clientHash);
		clientHash = 16777619u * (pMethods->m_typeId ^ clientHash);
		clientHash = 16777619u * (static_cast<uint32_t>(pMethods->m_direction) ^ clientHash);
		clientHash = 16777619u * (pMethods->m_tokenId ^ clientHash);
	}

	uint32_t serverHash = clientHash;
	const uint16_t numVariables = layout.m_variablesSize;
	for (uint16_t varIdx = 0; varIdx < numVariables; ++varIdx)
	{
		const CSerializedEntityLayout::SVariable& variable = layout.GetVariable(varIdx);
		if (variable.m_nameHash != 0 || variable.m_typeId != 0)
		{
			const uint32_t filterFlags = static_cast<uint16_t>(variable.m_filterFlags);
			if (variable.ShouldSendToGameClient())
			{
				clientHash = 16777619u * (varIdx ^ clientHash);
				clientHash = 16777619u * (variable.m_nameHash ^ clientHash);
				clientHash = 16777619u * (variable.m_typeId ^ clientHash);
				clientHash = 16777619u * (static_cast<uint16_t>(variable.m_tokenId) ^ clientHash);
				clientHash = 16777619u * (filterFlags ^ clientHash);
			}

			serverHash = 16777619u * (varIdx ^ serverHash);
			serverHash = 16777619u * (variable.m_nameHash ^ serverHash);
			serverHash = 16777619u * (variable.m_typeId ^ serverHash);
			serverHash = 16777619u * (static_cast<uint16_t>(variable.m_tokenId) ^ serverHash);
			serverHash = 16777619u * (filterFlags ^ serverHash);
		}
	}

	m_clientLayoutHash = clientHash;
	m_serverLayoutHash = serverHash;
}

bool CReplicatedEntity::CreateStowPolicyCache()
{
	if (m_pAutoStowPolicy != nullptr)
	{
		return true;
	}

	if (IsReplicationRoot())
	{
		SStowPolicyCache cache;
		if (cache.UpdateIndex(m_layout))
		{
			m_pAutoStowPolicy = std::make_unique<SStowPolicyCache>(cache);
			return true;
		}
	}

	return false;
}

void CReplicatedEntity::InitEntitySpawnParams(const SConnectionId& connectionId, SEntitySpawnParams& entitySpawnParams) const
{
	const bool overrideParentAndTransform = IsIndependentlyStreamable()
		&& connectionId != SConnectionId()
		&& !m_pParent->TestBoundToView(connectionId);

	if (overrideParentAndTransform)
	{
		const SParentAndTransform overridden = CreateOverriddenParentAndTransform(connectionId);
		OnInitEntitySpawnParams(overridden.m_transform, overridden.m_parentId, overridden.m_parentAttachId, entitySpawnParams);
	}
	else
	{
		OnInitEntitySpawnParams(m_transform, m_parentId, m_parentAttachId, entitySpawnParams);
	}
}

void CReplicatedEntity::OnInitEntitySpawnParams(
	const CValidatedType<QuatTS_tpl<double>, &ValidatedQuatTSwDefaultInitializer, &QuatTSwIsValid>& transform,
	EntityId parentId,
	uint32_t parentAttachId,
	SEntitySpawnParams& entitySpawnParams) const
{
	const QuatTS_tpl<double>& parentRelativeTM = transform.Get();
	const IEntityClass* pClass = gEnv->pEntitySystem->GetClassRegistry()->FindClass(m_entityClassCRC);
	CRY_ASSERT_MESSAGE(
		pClass != nullptr,
		"entity class not found for entityId=%llu class id=%u",
		entitySpawnParams.id.m_value,
		m_entityClassCRC);

	entitySpawnParams.SetClass(pClass);

	for (const SNetworkBindParams::SComponentInfo& compInfo : m_components)
	{
		const CIGInplaceTrie<EComponentTypeIndex>::SEntry compId = gEnv->pEntityComponentSystem->GetComponentIdFromStringHash(compInfo.m_hashID);
		entitySpawnParams.AddComponentToSpawn(compId);
	}

	uint32_t spawnFlags = static_cast<uint32_t>(m_flags) & 0xDEFFFFFFu;
	if (!gEnv->bEditor || (gEnv->pGame != nullptr && gEnv->bEditorGameMode))
	{
		spawnFlags = static_cast<uint32_t>(m_flags) & 0xDEFFFFFEu;
	}
	entitySpawnParams.AddFlags(static_cast<EEntityFlags>(spawnFlags));

	if (parentId != INVALID_ENTITYID)
	{
		if (parentAttachId == g_attachId)
		{
			entitySpawnParams.AttachToParentEntity(parentId, parentRelativeTM, SEntitySpawnParams::EParentAttachType::Normal);
		}
		else if (parentAttachId == g_zoneAttachId)
		{
			entitySpawnParams.SetZoneTransform(parentRelativeTM, parentId);
		}
		else if (parentAttachId == g_interiorAttachId)
		{
			entitySpawnParams.AttachToParentEntity(parentId, parentRelativeTM, SEntitySpawnParams::EParentAttachType::Interior);
		}
		else if (parentAttachId == 0)
		{
			cigTrace(
				ESeverity::Error,
				{ ETraceTag::Team_Network, ETraceTag::Network, ETraceTag::Replication, ETraceTag::Entity },
				"Invalid Parent Attach Id",
				"Invalid parent attach id on entity id=$$ to parent id=$$ class=\"$$\" - entityId=$$, lookupId={$$, $$}, className=\"$$\", classCrc=$$",
				cigTraceFld_entityId<cigTraceFldDef_EntityId>(m_entityId),
				cigTraceFld_text<cigTraceFldDef_Name>(pClass->GetName()),
				cigTraceFld_entityId<cigTraceFldDef_EntityId>(parentId),
				cigTraceFld_text<cigTraceFldDef_Name>(
					m_pParent.IsValid()
						? gEnv->pEntitySystem->GetClassRegistry()->FindClass(m_pParent->m_entityClassCRC)->GetName()
						: "no parent"),
				cigTraceFld_entityId<cigTraceFldDef_EntityId>(m_entityId),
				m_lookupId.GetIndex(),
				m_lookupId.GetSalt(),
				cigTraceFld_text<cigTraceFldDef_Text>(m_pClass->GetName()),
				m_entityClassCRC);

			entitySpawnParams.AttachToParentEntity(parentId, parentRelativeTM, SEntitySpawnParams::EParentAttachType::Normal);
		}
		else
		{
			entitySpawnParams.AttachToItemPort(parentId, parentAttachId, parentRelativeTM);
		}
	}

	entitySpawnParams.SetOwnership(m_ownership);

	std::vector<STag, TempAllocator<STag>> tags;
	tags.reserve(m_replicatedTags.size());
	for (uint32_t tagHash : m_replicatedTags)
	{
		const STag tag = gEnv->pTagDatabase->GetTagFromGUIDHash(tagHash);
		CRY_ASSERT_MESSAGE(
			tag.IsValid(),
			"Replicated entity tag was not found in the tag database [class=%s,hash=%u]",
			pClass->GetName(),
			tagHash);
		if (tag.IsValid())
		{
			tags.push_back(tag);
		}
	}
	entitySpawnParams.AddTags(tags);
}

std::shared_ptr<IEntitySnapshot> CReplicatedEntity::CreateEntitySnapshot() const
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

	std::shared_ptr<CEntitySnapshotBinary> pSnapshot = std::make_shared<CEntitySnapshotBinary>();

	const CCigDynamicBitSet<64>& everDirtyList = m_layout.GetEverDirtyList();
	const uint32_t bitSetSize = everDirtyList.Size();
	for (uint32_t varIndex = everDirtyList.FindFirstSet(0); varIndex != bitSetSize; varIndex = everDirtyList.FindFirstSet(varIndex + 1))
	{
		const CSerializedEntityLayout::SVariable& variable = m_layout.GetVariable(static_cast<uint16_t>(varIndex));
		if (variable.m_buffer.size() != 0)
		{
			pSnapshot->m_data.Set(variable.m_nameHash, variable.m_typeId, variable.m_filterFlags, variable.m_buffer);
		}
	}

	const uint64_t weakPtrValue = CigPODWeakPtr<const CReplicatedEntity>::make_from_this(this).m_ptrAndSalt;
	CSerializedBuffer weakPtrBuffer;
	weakPtrBuffer.resize(sizeof(uint64_t));
	*reinterpret_cast<uint64_t*>(weakPtrBuffer.data()) = weakPtrValue;
	pSnapshot->m_data.Set(
		g_replicatedEntityHandleSnapshotHash,
		g_replicatedEntityHandleSnapshotTypeId,
		ESerializedVariableFilterFlags::eSVF_None,
		weakPtrBuffer);

	return pSnapshot;
}

void CReplicatedEntity::UpdateStarHash(CStarHashService* pStarHashService)
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

	if (pStarHashService == nullptr)
	{
		return;
	}

	const CigPODWeakPtr<CReplicatedEntity> pSelfWeak = CigPODWeakPtr<CReplicatedEntity>::make_from_this(this);

	if (m_starHashEntry.m_starHash.nValue0 == -1 && m_starHashEntry.m_starHash.nValue1 == -1)
	{
		if (IsStarHashable())
		{
			if (m_parentId != INVALID_ENTITYID)
			{
				CRY_ASSERT_MESSAGE(
					!m_parentId || GetParent()->IsZoneHost() || GetParent()->IsUnstreamable() || (m_parentAttachId == g_zoneAttachId),
					"Streaming group roots must be owned by either a zonehost or an unstreamable entity. entityId=%llu, parentId=%llu, attachId=%u",
					m_entityId.m_value,
					m_parentId.m_value,
					m_parentAttachId);
			}

			SStarHashEntry newEntry;
			newEntry.m_hostEntityId = m_parentId;
			StarHash::InitEncoder(m_transform.Get().t, static_cast<float>(m_streamingGroupRadius.Get()), newEntry.m_starHash);
			pStarHashService->OnStreamingGroupCreated(pSelfWeak, m_parentId, newEntry.m_starHash);
			m_starHashEntry = newEntry;

			if (CNetCVars::Get().net_debug_star_hash != 0)
			{
				const Vec3_tpl<double> decoded = StarHash::InitDecoder(newEntry.m_starHash);
				CryLogAlways(
					"[Star Hash] %s: Add streaming group root - entityId=%llu, name=\"%s\", zoneEntityId=%llu, starHash={%f, %f, %f}",
					"CReplicatedEntity::UpdateStarHash",
					m_entityId.m_value,
					GetName(),
					m_parentId.m_value,
					decoded.x,
					decoded.y,
					decoded.z);
			}
		}
		return;
	}

	if (!IsStarHashable())
	{
		if (CNetCVars::Get().net_debug_star_hash != 0)
		{
			const Vec3_tpl<double> decoded = StarHash::InitDecoder(m_starHashEntry.m_starHash);
			CryLogAlways(
				"[Star Hash] %s: Remove streaming group root - entityId=%llu, name=\"%s\", zoneEntityId=%llu, starHash={%f, %f, %f}",
				"CReplicatedEntity::UpdateStarHash",
				m_entityId.m_value,
				GetName(),
				m_starHashEntry.m_hostEntityId.m_value,
				decoded.x,
				decoded.y,
				decoded.z);
		}

		pStarHashService->OnStreamingGroupDestroyed(pSelfWeak, m_starHashEntry.m_hostEntityId, m_starHashEntry.m_starHash);
		m_starHashEntry.m_starHash.nValue0 = -1;
		m_starHashEntry.m_starHash.nValue1 = -1;
		m_starHashEntry.m_hostEntityId = INVALID_ENTITYID;
		return;
	}

	SStarHashEntry newEntry;
	newEntry.m_hostEntityId = m_parentId;
	StarHash::InitEncoder(m_transform.Get().t, static_cast<float>(m_streamingGroupRadius.Get()), newEntry.m_starHash);

	if (m_starHashEntry.m_hostEntityId != newEntry.m_hostEntityId)
	{
		if (m_parentId != INVALID_ENTITYID)
		{
			CRY_ASSERT_MESSAGE(
				!m_parentId || GetParent()->IsZoneHost() || GetParent()->IsUnstreamable() || (m_parentAttachId == g_zoneAttachId),
				"Streaming group roots must be owned by either a zonehost or an unstreamable entity. entityId=%llu, parentId=%llu, attachId=%u",
				m_entityId.m_value,
				m_parentId.m_value,
				m_parentAttachId);
		}

		if (CNetCVars::Get().net_debug_star_hash != 0)
		{
			const Vec3_tpl<double> decoded = StarHash::InitDecoder(newEntry.m_starHash);
			CryLogAlways(
				"[Star Hash] %s: Zone changed streaming group root - entityId=%llu, name=\"%s\", zoneEntityId=%llu, starHash={%f, %f, %f}",
				"CReplicatedEntity::UpdateStarHash",
				m_entityId.m_value,
				GetName(),
				newEntry.m_hostEntityId.m_value,
				decoded.x,
				decoded.y,
				decoded.z);
		}

		pStarHashService->OnStreamingGroupHostChange(
			pSelfWeak,
			m_starHashEntry.m_hostEntityId,
			newEntry.m_hostEntityId,
			m_starHashEntry.m_starHash,
			newEntry.m_starHash);
		m_starHashEntry = newEntry;
		return;
	}

	if (m_starHashEntry.m_starHash.nValue0 != newEntry.m_starHash.nValue0
		|| m_starHashEntry.m_starHash.nValue1 != newEntry.m_starHash.nValue1)
	{
		if (m_parentId != INVALID_ENTITYID)
		{
			CRY_ASSERT_MESSAGE(
				!m_parentId || GetParent()->IsZoneHost() || GetParent()->IsUnstreamable() || (m_parentAttachId == g_zoneAttachId),
				"Streaming group roots must be owned by either a zonehost or an unstreamable entity. entityId=%llu, parentId=%llu, attachId=%u",
				m_entityId.m_value,
				m_parentId.m_value,
				m_parentAttachId);
		}

		if (CNetCVars::Get().net_debug_star_hash != 0)
		{
			const Vec3_tpl<double> decoded = StarHash::InitDecoder(newEntry.m_starHash);
			CryLogAlways(
				"[Star Hash] %s: Moved streaming group root - entityId=%llu, name=\"%s\", zoneEntityId=%llu, starHash={%f, %f, %f}",
				"CReplicatedEntity::UpdateStarHash",
				m_entityId.m_value,
				GetName(),
				newEntry.m_hostEntityId.m_value,
				decoded.x,
				decoded.y,
				decoded.z);
		}

		pStarHashService->OnStarHashChanged(pSelfWeak, newEntry.m_hostEntityId, m_starHashEntry.m_starHash, newEntry.m_starHash);
		m_starHashEntry = newEntry;
		return;
	}

	pStarHashService->OnFlagsChanged(pSelfWeak, m_parentId);
}

void CReplicatedEntity::DestroyStarHash(CStarHashService* pStarHashService)
{
	if (pStarHashService != nullptr)
	{
		if (m_starHashEntry.m_starHash.nValue0 != -1 || m_starHashEntry.m_starHash.nValue1 != -1)
		{
			pStarHashService->OnStreamingGroupDestroyed(
				CigPODWeakPtr<CReplicatedEntity>::make_from_this(this),
				m_starHashEntry.m_hostEntityId,
				m_starHashEntry.m_starHash);
			m_starHashEntry.m_starHash.nValue0 = -1;
			m_starHashEntry.m_starHash.nValue1 = -1;
			m_starHashEntry.m_hostEntityId = INVALID_ENTITYID;
		}
	}
}

void CReplicatedEntity::ForceStreamInEntity(
	CReplicationModel* pModel,
	CigPODWeakPtr<CReplicatedEntity> pOldParentRepEnt,
	bool forceStreamIn)
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

	const uint32_t contextFlags = pModel->GetContextFlags();
	if ((contextFlags & 2u) == 0 && (contextFlags & 1u) == 0)
	{
		cigTrace(
			ESeverity::Error,
			{ ETraceTag::Team_Network, ETraceTag::Network, ETraceTag::Replication, static_cast<ETraceTag>(165) },
			"Force Stream In Streaming Disabled",
			"Tried to set/unset force stream in on an entity in a game mode where streaming is disabled");
		return;
	}

	if (!IsReplicationRoot())
	{
		cigTrace(
			ESeverity::Error,
			{ ETraceTag::Team_Network, ETraceTag::Network, ETraceTag::Replication, static_cast<ETraceTag>(165) },
			"Force Stream In Not Replication Root",
			"Was asked to set/unset force stream in on an entity that is not a replication root id=$$ name=\"$$\"",
			cigTraceFld_entityId<cigTraceFldDef_EntityId>(m_entityId),
			cigTraceFld_text<cigTraceFldDef_Name>(GetName()));
		return;
	}

	if (!forceStreamIn && HasForceStreamedInModifier())
	{
		ClearModifier(EReplicatedEntityModifiers::ForceStreamIn);
		pModel->UpdateForceStreamedInEntityHierarchy(CigPODWeakPtr<CReplicatedEntity>::make_from_this(this), false);
		return;
	}

	if (pOldParentRepEnt != m_pParent && m_pParent.IsValid())
	{
		if (pOldParentRepEnt.IsValid())
		{
			pModel->UpdateForceStreamedInEntityHierarchy(pOldParentRepEnt, false);
		}
		pModel->UpdateForceStreamedInEntityHierarchy(m_pParent, true);
		return;
	}

	if (forceStreamIn && !HasForceStreamedInModifier())
	{
		if (IsForceStreamedOut())
		{
			cigTrace(
				ESeverity::Warning,
				{ ETraceTag::Team_Network, ETraceTag::Network, ETraceTag::Replication, static_cast<ETraceTag>(165) },
				"Currently Force Streamed Out",
				"Tried to set force stream in on entity that is force streamed out. Resetting the entity state before attempting to force stream in. id=$$ name=\"$$\"",
				cigTraceFld_entityId<cigTraceFldDef_EntityId>(m_entityId),
				cigTraceFld_text<cigTraceFldDef_Name>(GetName()));

			if (gEnv->bEditor)
			{
				CryGUID guid;
				if (gEnv->pGame->GetGameToEditorInterface()->ResolveEntityGUIDQuery(m_entityId, &guid))
				{
					SetFlags(ENTITY_FLAG_EDITOR_UNREMOVABLE);
				}
			}

			ClearFlags(ENTITY_FLAG_FORCE_STREAM_OUT);
		}

		SetModifier(EReplicatedEntityModifiers::ForceStreamIn);
		pModel->UpdateForceStreamedInEntityHierarchy(CigPODWeakPtr<CReplicatedEntity>::make_from_this(this), true);
	}
}

CigResult<SRequestTokenSuccess, ERequestTokenFailure> CReplicatedEntity::RequestToken(
	const STokenRequestParams& requestParams,
	SNetworkNodeId requesterNodeId,
	bool requesterIsServer)
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

	if (requestParams.m_tokenId >= m_layout.GetNumTokens())
	{
		CRY_ASSERT_MESSAGE(false, "tokenId is invalid");
		return CigResult<SRequestTokenSuccess, ERequestTokenFailure>::MakeError(ERequestTokenFailure::NoEvent);
	}

	const CSerializedEntityLayout::SToken& token = m_layout.GetToken(requestParams.m_tokenId);
	if (token.m_isServerOnly && !requesterIsServer)
	{
		return CigResult<SRequestTokenSuccess, ERequestTokenFailure>::MakeError(ERequestTokenFailure::UnauthorizedRequestedServerOnly);
	}

	eastl::fixed_vector<STokenHolder, 1, 1, eastl::allocator>& ownerQueue = m_tokenOwnerQueues[requestParams.m_tokenId];
	for (const STokenHolder& holder : ownerQueue)
	{
		if (holder.m_networkNodeId == requesterNodeId)
		{
			return CigResult<SRequestTokenSuccess, ERequestTokenFailure>::MakeError(ERequestTokenFailure::NoEvent);
		}
	}

	const size_t prevSize = ownerQueue.size();
	if (requestParams.m_noQueue && prevSize >= token.m_maxOwners)
	{
		return CigResult<SRequestTokenSuccess, ERequestTokenFailure>::MakeError(static_cast<ERequestTokenFailure>(1));
	}

	STokenHolder newHolder;
	newHolder.m_networkNodeId = requesterNodeId;
	newHolder.m_requestId = requestParams.m_requestId;
	ownerQueue.push_back(newHolder);
	CRY_ASSERT(!ownerQueue.empty());

	if (prevSize >= token.m_maxOwners)
	{
		SRequestTokenSuccess success;
		success.m_shouldSendEvent = false;
		success.m_authorityLostOwnership = false;
		return CigResult<SRequestTokenSuccess, ERequestTokenFailure>::MakeSuccess(success);
	}

	SRequestTokenSuccess success;
	success.m_shouldSendEvent = true;
	success.m_authorityLostOwnership = (token.m_preferredOwner == EPreferredTokenOwner::PlayerOwner && ownerQueue.size() == 1);
	return CigResult<SRequestTokenSuccess, ERequestTokenFailure>::MakeSuccess(success);
}

CigResult<CReplicatedEntity::SReleaseTokenSuccess, CReplicatedEntity::SReleaseTokenFailure> CReplicatedEntity::ReleaseToken(
	uint16_t tokenId,
	SNetworkNodeId requesterNodeId)
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

	if (tokenId >= m_layout.GetNumTokens())
	{
		CRY_ASSERT_MESSAGE(false, "tokenId is outside the bounds of m_layout");
		SReleaseTokenFailure failure;
		failure.m_shouldDefaultToAuthority = false;
		return CigResult<SReleaseTokenSuccess, SReleaseTokenFailure>::MakeError(failure);
	}

	const CSerializedEntityLayout::SToken& token = m_layout.GetToken(tokenId);
	eastl::fixed_vector<STokenHolder, 1, 1, eastl::allocator>& ownerQueue = m_tokenOwnerQueues[tokenId];

	eastl::fixed_vector<STokenHolder, 1, 1, eastl::allocator>::iterator it = ownerQueue.begin();
	for (; it != ownerQueue.end(); ++it)
	{
		if (it->m_networkNodeId == requesterNodeId)
		{
			break;
		}
	}

	if (it == ownerQueue.end())
	{
		SReleaseTokenFailure failure;
		failure.m_shouldDefaultToAuthority = false;
		return CigResult<SReleaseTokenSuccess, SReleaseTokenFailure>::MakeError(failure);
	}

	ownerQueue.erase(it);

	if (ownerQueue.size() >= token.m_maxOwners)
	{
		const STokenHolder& nextOwner = ownerQueue[token.m_maxOwners - 1];
		SReleaseTokenSuccess success;
		success.m_networkNodeId = nextOwner.m_networkNodeId;
		success.m_requestId = nextOwner.m_requestId;
		return CigResult<SReleaseTokenSuccess, SReleaseTokenFailure>::MakeSuccess(success);
	}

	SReleaseTokenFailure failure;
	failure.m_shouldDefaultToAuthority = (token.m_preferredOwner == EPreferredTokenOwner::PlayerOwner && ownerQueue.empty());
	return CigResult<SReleaseTokenSuccess, SReleaseTokenFailure>::MakeError(failure);
}

void CReplicatedEntity::GrantPlayerOwnedTokens(SNetworkNodeId playerNodeId)
{
	const uint16_t numTokens = m_layout.GetNumTokens();
	for (uint16_t tokenId = 0; tokenId < numTokens; ++tokenId)
	{
		if (m_layout.GetToken(tokenId).m_preferredOwner == EPreferredTokenOwner::PlayerOwner)
		{
			eastl::fixed_vector<STokenHolder, 1, 1, eastl::allocator>& ownerQueue = m_tokenOwnerQueues[tokenId];
			ownerQueue.clear();
			STokenHolder holder;
			holder.m_networkNodeId = playerNodeId;
			holder.m_requestId = 0;
			ownerQueue.push_back(holder);
			CRY_ASSERT(!ownerQueue.empty());
		}
	}
}

bool CReplicatedEntity::IsTokenOwner(uint16_t tokenId, SNetworkNodeId nodeId, bool hasAuthority) const
{
	if (tokenId >= m_tokenOwnerQueues.size())
	{
		CRY_ASSERT_MESSAGE(false, "Invalid tokenId");
		return false;
	}

	const CSerializedEntityLayout::SToken& token = m_layout.GetToken(tokenId);
	const eastl::fixed_vector<STokenHolder, 1, 1, eastl::allocator>& ownerQueue = m_tokenOwnerQueues[tokenId];

	if (ownerQueue.empty())
	{
		return hasAuthority && token.m_preferredOwner == EPreferredTokenOwner::PlayerOwner;
	}

	for (size_t i = 0; i < ownerQueue.size(); ++i)
	{
		if (ownerQueue[i].m_networkNodeId == nodeId)
		{
			return i < token.m_maxOwners;
		}
	}

	return false;
}

std::vector<uint16_t, TempAllocator<uint16_t>> CReplicatedEntity::GetDefaultOwnedTokens() const
{
	std::vector<uint16_t, TempAllocator<uint16_t>> ownedTokens;
	const uint16_t numTokens = m_layout.GetNumTokens();
	for (uint16_t tokenId = 0; tokenId < numTokens; ++tokenId)
	{
		if (m_layout.GetToken(tokenId).m_preferredOwner == EPreferredTokenOwner::PlayerOwner
			&& m_tokenOwnerQueues[tokenId].empty())
		{
			if (ownedTokens.empty())
			{
				ownedTokens.reserve(numTokens);
			}
			ownedTokens.push_back(tokenId);
		}
	}
	return ownedTokens;
}

void CReplicatedEntity::GetTokenOwners(uint16_t tokenId, std::vector<SNetworkNodeId, TempAllocator<SNetworkNodeId>>& outOwners) const
{
	const CSerializedEntityLayout::SToken& token = m_layout.GetToken(tokenId);
	const eastl::fixed_vector<STokenHolder, 1, 1, eastl::allocator>& ownerQueue = m_tokenOwnerQueues[tokenId];
	const size_t numOwners = (ownerQueue.size() < token.m_maxOwners) ? ownerQueue.size() : token.m_maxOwners;
	outOwners.reserve(numOwners);
	for (size_t i = 0; i < numOwners; ++i)
	{
		outOwners.push_back(ownerQueue[i].m_networkNodeId);
	}
}

bool CReplicatedEntity::CanBeStreamingRoot() const
{
	if (!IsReplicationRoot())
	{
		return false;
	}

	if (!m_pParent.IsValid())
	{
		return true;
	}

	if (CNetCVars::Get().net_enable_streamable_streaming_root_parents != 0 && m_pParent->IsZoneHost())
	{
		return true;
	}

	return m_pParent->IsUnstreamable();
}

bool CReplicatedEntity::IsMoveable() const
{
	return m_pClass->m_itemType == EItemType::NOITEM_Vehicle || m_pClass->m_itemType == EItemType::NOITEM_Player;
}

bool CReplicatedEntity::ValidateRemoteMethodCall(const SRemoteMethodCall& remoteCall) const
{
	if (remoteCall.m_methodId < m_layout.GetNumRemoteMethods())
	{
		return true;
	}

	cigTrace(
		ESeverity::Error,
		{ ETraceTag::Team_Network, ETraceTag::Network, ETraceTag::Replication, ETraceTag::Entity },
		"Invalid Remote Method Id",
		"Ignoring received remote method call because index=[$$] is invalid numMethods=[$$] entityId=$$, lookupId={$$, $$}, className=\"$$\", classCrc=$$",
		cig_trace::details::SField_ulong<cigTraceFldDef_UInt>(remoteCall.m_methodId),
		cig_trace::details::SField_ulong<cigTraceFldDef_UInt>(m_layout.GetNumRemoteMethods()),
		cigTraceFld_entityId<cigTraceFldDef_EntityId>(m_entityId),
		m_lookupId.GetIndex(),
		m_lookupId.GetSalt(),
		cigTraceFld_text<cigTraceFldDef_Text>(m_pClass->GetName()),
		m_entityClassCRC);

	return false;
}

void CReplicatedEntity::CacheDirtyStateFromGame(
	const SConnectionId& modifiedBy,
	uint16_t dirtyFlags,
	const CCigDynamicBitSet<64>& fromGameDirtyVariables)
{
	if (dirtyFlags == 0)
	{
		return;
	}

	++m_currentSeq;

	if ((dirtyFlags & ~static_cast<uint16_t>(eENDF_Variables)) != 0)
	{
		UpdateDirtyPropertySequenceNumbers(modifiedBy, dirtyFlags, false);
	}

	if ((dirtyFlags & eENDF_Variables) != 0)
	{
		CRY_ASSERT(fromGameDirtyVariables.Size() == m_layout.GetDirtyToNetworkList().Size());

		const uint32_t bitSetSize = fromGameDirtyVariables.Size();
		for (uint32_t varIndex = fromGameDirtyVariables.FindFirstSet(0); varIndex != bitSetSize; varIndex = fromGameDirtyVariables.FindFirstSet(varIndex + 1))
		{
			const uint16_t varIdx = static_cast<uint16_t>(varIndex);
			m_variablesSequenceInfo[varIdx].m_sequenceNumber = m_currentSeq;
			m_variablesSequenceInfo[varIdx].m_lastModifiedByIndexAndSalt = modifiedBy.m_indexAndSalt;
			m_layout.GetDirtyToNetworkList().Set(varIdx);
			m_layout.GetEverDirtyList().Set(varIdx);
		}
	}
}

bool CReplicatedEntity::OverrideVariables(
	const SConnectionId& modifiedBy,
	const std::vector<uint16_t, TempAllocator<uint16_t>>& variableIndices,
	const std::vector<CSerializedBuffer, TempAllocator<CSerializedBuffer>>& variableData)
{
	CRY_ASSERT(variableIndices.size() == variableData.size());

	++m_currentSeq;
	bool anyChanged = false;

	for (size_t i = 0; i < variableIndices.size(); ++i)
	{
		const uint16_t varIndex = variableIndices[i];
		const CSerializedBuffer& srcBuffer = variableData[i];
		CSerializedEntityLayout::SVariable& variable = m_layout.GetVariable(varIndex);

		const uint32_t newCrc = srcBuffer.get_crc32();
		if (variable.m_cachedCrc != newCrc)
		{
			variable.m_cachedCrc = newCrc;
			variable.m_buffer.resize(srcBuffer.size());
			std::memcpy(variable.m_buffer.data(), srcBuffer.data(), srcBuffer.size());

			m_variablesSequenceInfo[varIndex].m_sequenceNumber = m_currentSeq;
			m_variablesSequenceInfo[varIndex].m_lastModifiedByIndexAndSalt = modifiedBy.m_indexAndSalt;
			m_layout.GetDirtyToNetworkList().Set(varIndex);
			m_layout.GetEverDirtyList().Set(varIndex);
			anyChanged = true;
		}
	}

	return anyChanged;
}

void CReplicatedEntity::UpdateDirtyPropertySequenceNumbers(
	const SConnectionId& modifiedBy,
	uint16_t dirtyFlags,
	bool incrementSequence)
{
	if (incrementSequence)
	{
		++m_currentSeq;
	}

	uint16_t remainingFlags = dirtyFlags;
	while (remainingFlags != 0)
	{
		unsigned long bitIndex = 0;
		_BitScanForward(&bitIndex, remainingFlags);
		if (bitIndex >= kNumPropertyDirtyFlags)
		{
			break;
		}

		const uint16_t bitMask = static_cast<uint16_t>(1u << bitIndex);
		CRY_ASSERT((remainingFlags & bitMask) != 0);

		m_propertiesSequenceInfo[bitIndex].m_sequenceNumber = m_currentSeq;
		m_propertiesSequenceInfo[bitIndex].m_lastModifiedByIndexAndSalt = modifiedBy.m_indexAndSalt;
		remainingFlags &= ~bitMask;
	}
}

SParentAndTransform CReplicatedEntity::CreateOverriddenParentAndTransform(const SConnectionId& connectionId) const
{
	CRY_ASSERT(connectionId != SConnectionId());

	QuatTS_tpl<double> accumulatedTransform(IDENTITY);
	CigPODWeakPtr<const CReplicatedEntity> pCurRepEnt = CigPODWeakPtr<const CReplicatedEntity>::make_from_this(this);

	while (pCurRepEnt.IsValid() && !pCurRepEnt->IsUniverseRoot())
	{
		accumulatedTransform = pCurRepEnt->GetTransform().Get() * accumulatedTransform;
		CRY_ASSERT_MESSAGE(pCurRepEnt->GetParent().IsValid(), "Replicated entity has no parent - entityId=%llu", pCurRepEnt->GetEntityId().m_value);
		pCurRepEnt = pCurRepEnt->GetParent();
		if (!pCurRepEnt.IsValid())
		{
			break;
		}
		if (pCurRepEnt->IsZoneHost() && pCurRepEnt->TestBoundToView(connectionId))
		{
			break;
		}
	}

	if (pCurRepEnt.IsValid() && pCurRepEnt->IsUniverseRoot() && !pCurRepEnt->TestBoundToView(connectionId))
	{
		CRY_ASSERT_MESSAGE(false, "No parent entity that is both a zone host and bound. Set the transform to identity with the universe as parent");
		accumulatedTransform.SetIdentity();
	}

	SParentAndTransform result;
	result.m_transform.Set(accumulatedTransform);
	result.m_parentId = pCurRepEnt.IsValid() ? pCurRepEnt->GetEntityId() : INVALID_ENTITYID;
	result.m_parentAttachId = g_zoneAttachId;
	return result;
}

CryStackStringT<char, 512> CReplicatedEntity::FormatEntityInfoAsString() const
{
	const char* szParentAttachType = "Item";
	if (m_parentAttachId == g_zoneAttachId)
	{
		szParentAttachType = "Zone";
	}
	else if (m_parentAttachId == g_attachId)
	{
		szParentAttachType = "Attach";
	}
	else if (m_parentAttachId == g_interiorAttachId)
	{
		szParentAttachType = "Attach (Interior)";
	}

	const EItemType itemType = m_pClass->m_itemType;
	const int isMoveable = (itemType == EItemType::NOITEM_Vehicle || itemType == EItemType::NOITEM_Player) ? 1 : 0;
	const int isVehicle = (itemType == EItemType::NOITEM_Vehicle) ? 1 : 0;

	CryStackStringT<char, 512> result;
	result.Format(
		"  %20llu, name=%64s, class=%64s(CRC=%10u), isMoveable=%d, isVehicle=%d, parent=%20llu, parentAttachId=%10u, parentAttachType=%6s",
		m_entityId.m_value,
		GetName(),
		m_pClass->GetName(),
		m_entityClassCRC,
		isMoveable,
		isVehicle,
		m_parentId.m_value,
		m_parentAttachId,
		szParentAttachType);
	return result;
}

bool SStowPolicyCache::UpdateIndex(const CSerializedEntityLayout& layout)
{
	const uint16_t numVariables = layout.m_variablesSize;
	if (m_index < numVariables
		&& layout.m_pVariables[m_index].m_nameHash == g_autoStowPolicyVarHash
		&& layout.m_pVariables[m_index].m_typeId == g_autoStowPolicySnapshotTypeId)
	{
		return true;
	}

	uint16_t foundIndex = 0xFFFFu;
	for (uint16_t i = 0; i < numVariables; ++i)
	{
		if (layout.m_pVariables[i].m_nameHash == g_autoStowPolicyVarHash)
		{
			foundIndex = i;
			break;
		}
	}

	m_index = foundIndex;
	m_crc = 0;

	if (m_index >= numVariables)
	{
		return false;
	}

	if (layout.GetVariable(m_index).m_typeId != g_autoStowPolicySnapshotTypeId)
	{
		m_index = 0xFFFFu;
		return false;
	}

	return true;
}

void SStowPolicyCache::ReadFromSerializedVariable(const CSerializedEntityLayout& layout)
{
	if (!UpdateIndex(layout))
	{
		cigTrace(
			ESeverity::Error,
			{ ETraceTag::Team_Network, ETraceTag::Network, ETraceTag::Replication, ETraceTag::Entity },
			"AutoStow Index Invalid on Read",
			"AutoStow Index Invalid on Read");
		return;
	}

	const CSerializedEntityLayout::SVariable& variable = layout.GetVariable(m_index);
	if (variable.m_cachedCrc != m_crc && variable.m_typeId == SerializedGetTypeId<SAutoStowPolicy>())
	{
		CBitStream stream(variable.m_buffer.data(), variable.m_buffer.size() * 8, false);
		CSerializedStreamReader reader(stream);
		SSerializedMetaData<SAutoStowPolicy>::VisitStruct(reader, m_policy);
		if (stream.GetBitPos() == stream.GetBufferBits())
		{
			m_crc = variable.m_cachedCrc;
		}
	}
}

bool SStowPolicyCache::WriteToSerializedVariable(CSerializedEntityLayout& variables)
{
	if (!UpdateIndex(variables))
	{
		cigTrace(
			ESeverity::Error,
			{ ETraceTag::Team_Network, ETraceTag::Network, ETraceTag::Replication, ETraceTag::Entity },
			"AutoStow Index Invalid on Write",
			"AutoStow Index Invalid on Write");
		return false;
	}

	CSerializedEntityLayout::SVariable& variable = variables.GetVariable(m_index);
	const uint32_t oldCrc = variable.m_cachedCrc;
	if (variable.m_typeId != SerializedGetTypeId<SAutoStowPolicy>())
	{
		return false;
	}

	CSerializedSizeCalculator sizeCalc;
	SSerializedMetaData<SAutoStowPolicy>::VisitStruct(sizeCalc, m_policy);
	const size_t requiredBytes = (sizeCalc.GetTotalSizeInBits() + 7) >> 3;

	variable.m_buffer.resize(requiredBytes);
	CBitStream stream(variable.m_buffer.data(), variable.m_buffer.size() * 8, true);
	CSerializedStreamWriter writer(stream);
	SSerializedMetaData<SAutoStowPolicy>::VisitStruct(writer, m_policy);

	variable.m_cachedCrc = variable.m_buffer.get_crc32();
	return oldCrc != variable.m_cachedCrc;
}
