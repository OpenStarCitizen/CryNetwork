#include "StdAfx.h"
#include "ReplicatedEntityView.h"

#include "CigAssert.h"
#include "CigProfiling/CigProfile.h"
#include "NetCVars.h"
#include "Replication/ReplicatedEntity.h"
#include "Replication/ReplicationView.h"

static CigPODWeakPtrObjectAllocator<CReplicatedEntityView> g_replicatedEntityViewAllocator("CReplicatedEntityView");

void* CReplicatedEntityView::operator new(size_t size)
{
	return g_replicatedEntityViewAllocator.AllocateRawMemory();
}

void CReplicatedEntityView::operator delete(void* pToFree)
{
	g_replicatedEntityViewAllocator.DeallocateRawMemory(pToFree);
}

const char* CReplicatedEntityView::GetEntityClassName() const
{
	if (!m_pReplicatedEntity.IsValid())
	{
		return "<No Replicated Entity>";
	}
	return m_pReplicatedEntity->GetEntityClassName();
}

void CReplicatedEntityView::SetBindState(EBindState bindState)
{
	if (static_cast<uint32_t>(m_bindState) < static_cast<uint8_t>(bindState))
	{
		if (m_bindState == EBindState::Bound)
		{
			--m_pView->m_fullyBoundCount;
		}
		if (bindState == EBindState::Bound)
		{
			++m_pView->m_fullyBoundCount;
		}
		m_bindState = bindState;
	}
}

bool CReplicatedEntityView::SyncDirty(uint16_t dirtyPropertiesFlags, ESerializedVariableFilterFlags variableFilterFlags)
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

	uint16_t changedProps = 0;
	const uint32_t connectionIndexAndSalt = m_pView->GetConnectionId().m_indexAndSalt;
	uint32_t propFlags = static_cast<uint32_t>(dirtyPropertiesFlags) & ~static_cast<uint32_t>(eENDF_Variables);

	while (propFlags != 0)
	{
		uint32_t bitIndex = 0;
		_BitScanForward(reinterpret_cast<unsigned long*>(&bitIndex), propFlags);
		if (bitIndex >= CReplicatedEntity::kNumPropertyDirtyFlags)
		{
			break;
		}

		const uint16_t bit = static_cast<uint16_t>(1u << bitIndex);
		CRY_ASSERT((dirtyPropertiesFlags & bit) != 0);
		propFlags &= ~static_cast<uint32_t>(bit);

		const CReplicatedEntity::SSequenceInfo& propSeq = m_pReplicatedEntity->GetPropertySequenceInfo(static_cast<uint16_t>(bitIndex));
		if (propSeq.m_sequenceNumber > m_lastSyncSeq && propSeq.m_lastModifiedByIndexAndSalt != connectionIndexAndSalt)
		{
			changedProps |= bit;
		}
	}

	const bool layoutChanged = m_pReplicatedEntity->IsLayoutChanged();
	if ((dirtyPropertiesFlags & eENDF_Variables) != 0 || layoutChanged)
	{
		const CSerializedEntityLayout& layout = m_pReplicatedEntity->GetLayout();
		const CCigDynamicBitSet<64>& dirtyVariableList = layoutChanged ? layout.GetEverDirtyList() : layout.GetDirtyToNetworkList();
		const CSequenceNumber<uint32_t> compareSeq = layoutChanged ? m_lastAckedSeq : m_lastSyncSeq;

		if (layoutChanged || m_activeVariables.Size() == 0)
		{
			const uint16_t numVariables = (m_pView->GetRemoteHostType() == EHostType::GameClient)
				? layout.GetMaxNumClientVariables()
				: layout.GetNumVariables();
			m_activeVariables.Resize(0);
			m_activeVariables.Resize(numVariables);
		}

		uint32_t varIndex = dirtyVariableList.FindFirstSet(0);
		const uint32_t listSize = dirtyVariableList.Size();
		while (varIndex != listSize && static_cast<uint16_t>(varIndex) < m_activeVariables.Size())
		{
			const CSerializedEntityLayout::SVariable& var = layout.GetVariable(static_cast<uint16_t>(varIndex));
			if ((variableFilterFlags & var.m_filterFlags) != 0)
			{
				const CReplicatedEntity::SSequenceInfo& varSeq = m_pReplicatedEntity->GetVariableSequenceInfo(static_cast<uint16_t>(varIndex));
				if (varSeq.m_sequenceNumber > compareSeq && varSeq.m_lastModifiedByIndexAndSalt != connectionIndexAndSalt)
				{
					CRY_ASSERT((var.m_buffer.size() > 0) || !(CNetCVars::Get().net_assert_zero_bit_serialized_variables & 1));
					m_activeVariables.Set(static_cast<uint16_t>(varIndex));
					changedProps |= eENDF_Variables;
				}
			}
			varIndex = dirtyVariableList.FindFirstSet(varIndex + 1);
		}
	}

	const CSequenceNumber<uint32_t> currentSeq = m_pReplicatedEntity->GetCurrentSequenceNumber();
	m_lastSyncSeq = currentSeq;
	if (changedProps != 0)
	{
		m_activeProps |= changedProps;
		m_lastChangeSeq = currentSeq;
	}

	CRY_ASSERT(m_activeVariables.AnyBitsSet() == ((m_activeProps & eENDF_Variables) != 0));
	return changedProps != 0;
}

void CReplicatedEntityView::OnWrittenUpdate()
{
	CRY_ASSERT(m_lastChangeSeq >= m_lastWriteSeq);
	CRY_ASSERT(m_lastWriteSeq >= m_lastAckedSeq);
	m_lastWriteSeq = m_lastChangeSeq;
}

bool CReplicatedEntityView::Ack(CSequenceNumber<uint32_t> ack, bool delivered, uint8_t& ackStatusOut)
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

	uint8_t status = 0;
	const bool newerVersionSent = m_lastWriteSeq > ack;
	if (newerVersionSent)
	{
		status = EAckStatus::NewerVersionSent;
	}
	ackStatusOut = status;

	if (ack > m_lastAckedSeq)
	{
		CRY_ASSERT_MESSAGE(
			(ack <= m_lastWriteSeq) && (m_lastWriteSeq <= m_lastChangeSeq) && (m_lastChangeSeq <= GetReplicatedEntity()->GetCurrentSequenceNumber()),
			"Invalid net-entity sequence number in ack. ack=%u, m_lastAckedSeq=%u, m_lastWriteSeq=%u, m_lastChangeSeq=%u, cur=%u",
			ack.GetValue(),
			m_lastAckedSeq.GetValue(),
			m_lastWriteSeq.GetValue(),
			m_lastChangeSeq.GetValue(),
			GetReplicatedEntity()->GetCurrentSequenceNumber().GetValue());

		if (delivered)
		{
			m_lastAckedSeq = ack;
			ackStatusOut |= EAckStatus::Delivered;

			uint32_t propFlags = static_cast<uint32_t>(m_activeProps) & ~static_cast<uint32_t>(eENDF_Variables);
			while (propFlags != 0)
			{
				uint32_t bitIndex = 0;
				_BitScanForward(reinterpret_cast<unsigned long*>(&bitIndex), propFlags);
				if (bitIndex >= CReplicatedEntity::kNumPropertyDirtyFlags)
				{
					break;
				}

				const uint16_t bit = static_cast<uint16_t>(1u << bitIndex);
				CRY_ASSERT((m_activeProps & bit) != 0);
				propFlags &= ~static_cast<uint32_t>(bit);

				const CReplicatedEntity::SSequenceInfo& propSeq = m_pReplicatedEntity->GetPropertySequenceInfo(static_cast<uint16_t>(bitIndex));
				if (propSeq.m_sequenceNumber <= m_lastAckedSeq || propSeq.m_sequenceNumber > m_lastChangeSeq)
				{
					m_activeProps &= static_cast<uint16_t>(~bit);
				}
			}

			if ((m_activeProps & eENDF_Variables) != 0)
			{
				bool anyVariablesRemaining = false;
				uint32_t varIndex = m_activeVariables.FindFirstSet(0);
				const uint32_t numVariables = m_activeVariables.Size();
				while (varIndex != numVariables)
				{
					const CReplicatedEntity::SSequenceInfo& varSeq = m_pReplicatedEntity->GetVariableSequenceInfo(static_cast<uint16_t>(varIndex));
					if (varSeq.m_sequenceNumber <= m_lastAckedSeq || varSeq.m_sequenceNumber > m_lastChangeSeq)
					{
						m_activeVariables.Reset(static_cast<uint16_t>(varIndex));
					}
					else
					{
						anyVariablesRemaining = true;
					}
					varIndex = m_activeVariables.FindFirstSet(varIndex + 1);
				}

				if (!anyVariablesRemaining)
				{
					m_activeProps &= static_cast<uint16_t>(~eENDF_Variables);
				}
			}
		}

		CRY_ASSERT(m_activeVariables.AnyBitsSet() == ((m_activeProps & eENDF_Variables) != 0));
		return delivered || m_activeProps == 0 || newerVersionSent;
	}

	if (ack == m_lastAckedSeq && (m_modifiers & EReplicatedEntityViewModifiers::IndependentBind) != 0)
	{
		ackStatusOut |= EAckStatus::IndStreamableDupe;
		if (delivered)
		{
			m_activeProps = 0;
		}
	}

	ackStatusOut |= EAckStatus::DuplicateOrLate;
	return true;
}
