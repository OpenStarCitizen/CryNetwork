#pragma once

#include <cstdint>
#include <memory>
#include <utility>

#include "CigDynamicBitSet.h"
#include "CigPODWeakPtr.h"
#include "CryEntitySystem/IEntity.h"
#include <Network/SequenceNumber.h>
#include "Serialized/SerializedEntityLayout.h"

class CReplicationView;
class CReplicatedEntity;
struct SBindBatchData;

class CReplicatedEntityView
{
public:
	enum EAckStatus : uint8_t
	{
		Delivered = 0x1,
		NewerVersionSent = 0x2,
		DuplicateOrLate = 0x4,
		IndStreamableDupe = 0x8,
	};

	enum EBindState : uint8_t
	{
		Binding = 0x0,
		Bound = 0x1,
		Unbinding = 0x2,
	};

	enum EReplicatedEntityViewModifiers : uint8_t
	{
		IndependentBind = 0x1,
		StreamingBind = 0x2,
	};

	static void* operator new(size_t size);
	static void operator delete(void* pToFree);

	CReplicatedEntityView(
		CReplicationView* pView,
		EntityId entityId,
		CigPODWeakPtr<const CReplicatedEntity> pReplicatedEntity,
		CSequenceNumber<uint32_t> initialSeq)
		: m_pView(pView)
		, m_entityId(entityId)
		, m_pReplicatedEntity(pReplicatedEntity)
		, m_lastSyncSeq(initialSeq)
		, m_lastChangeSeq(initialSeq)
		, m_lastWriteSeq(initialSeq)
		, m_lastAckedSeq(initialSeq)
		, m_inflight(0)
		, m_activeProps(0)
		, m_numHeldTokens(0)
		, m_dirtyListBitFlags(0)
		, m_modifiers(0)
		, m_bindState(EBindState::Binding)
	{
	}

	void SetBlockedBindBatch(std::weak_ptr<SBindBatchData> bindBatchWeakPtr)
	{
		m_blockedBindBatchWeakPtr = std::move(bindBatchWeakPtr);
	}

	const char* GetEntityClassName() const;
	void SetBindState(EBindState bindState);
	bool SyncDirty(uint16_t dirtyPropertiesFlags, ESerializedVariableFilterFlags variableFilterFlags);
	void OnWrittenUpdate();
	bool Ack(CSequenceNumber<uint32_t> ack, bool delivered, uint8_t& ackStatusOut);

	CReplicationView* GetView() const
	{
		return m_pView;
	}

	EntityId GetEntityId() const
	{
		return m_entityId;
	}

	CigPODWeakPtr<const CReplicatedEntity> GetReplicatedEntity() const
	{
		return m_pReplicatedEntity;
	}

	const std::weak_ptr<SBindBatchData>& GetBlockedBindBatch() const
	{
		return m_blockedBindBatchWeakPtr;
	}

	const CCigDynamicBitSet<128>& GetActiveVariables() const
	{
		return m_activeVariables;
	}

	CCigDynamicBitSet<128>& GetActiveVariables()
	{
		return m_activeVariables;
	}

	CSequenceNumber<uint32_t> GetLastSyncSeq() const
	{
		return m_lastSyncSeq;
	}

	CSequenceNumber<uint32_t> GetLastChangeSeq() const
	{
		return m_lastChangeSeq;
	}

	CSequenceNumber<uint32_t> GetLastWriteSeq() const
	{
		return m_lastWriteSeq;
	}

	CSequenceNumber<uint32_t> GetLastAckedSeq() const
	{
		return m_lastAckedSeq;
	}

	uint32_t GetInflight() const
	{
		return m_inflight;
	}

	void IncrementInflight()
	{
		++m_inflight;
	}

	void DecrementInflight()
	{
		--m_inflight;
	}

	uint16_t GetActiveProps() const
	{
		return m_activeProps;
	}

	uint16_t GetNumHeldTokens() const
	{
		return m_numHeldTokens;
	}

	void IncrementHeldTokens()
	{
		++m_numHeldTokens;
	}

	void DecrementHeldTokens()
	{
		--m_numHeldTokens;
	}

	uint8_t GetDirtyListBitFlags() const
	{
		return m_dirtyListBitFlags;
	}

	void SetDirtyListBitFlags(uint8_t flags)
	{
		m_dirtyListBitFlags = flags;
	}

	uint8_t GetModifiers() const
	{
		return m_modifiers;
	}

	bool HasModifier(uint8_t modifier) const
	{
		return (m_modifiers & modifier) != 0;
	}

	void SetModifier(uint8_t modifier)
	{
		m_modifiers |= modifier;
	}

	void ClearModifier(uint8_t modifier)
	{
		m_modifiers &= static_cast<uint8_t>(~modifier);
	}

	EBindState GetBindState() const
	{
		return m_bindState;
	}

	bool IsEnabled() const
	{
		return m_bindState == EBindState::Bound;
	}

private:
	CReplicationView* const m_pView;
	const EntityId m_entityId;
	const CigPODWeakPtr<const CReplicatedEntity> m_pReplicatedEntity;
	std::weak_ptr<SBindBatchData> m_blockedBindBatchWeakPtr;
	CCigDynamicBitSet<128> m_activeVariables;
	CSequenceNumber<uint32_t> m_lastSyncSeq;
	CSequenceNumber<uint32_t> m_lastChangeSeq;
	CSequenceNumber<uint32_t> m_lastWriteSeq;
	CSequenceNumber<uint32_t> m_lastAckedSeq;
	uint32_t m_inflight;
	uint16_t m_activeProps;
	uint16_t m_numHeldTokens;
	uint8_t m_dirtyListBitFlags;
	uint8_t m_modifiers;
	EBindState m_bindState;
};

using CReplicatedEntityViewWeakPtr = CigPODWeakPtr<CReplicatedEntityView>;
using CReplicatedEntityViewWeakConstPtr = CigPODWeakPtr<const CReplicatedEntityView>;

struct SReplicatedEntityViewWeakPtrHash
{
	size_t operator()(CigPODWeakPtr<CReplicatedEntityView> ptr) const
	{
		return cig::hash<uint64_t>()(ptr.m_ptrAndSalt);
	}
};
