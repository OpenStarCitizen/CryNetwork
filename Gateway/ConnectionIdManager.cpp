#include "StdAfx.h"
#include "ConnectionIdManager.h"

static CConnectionIdManager g_connectionIdManager;

CConnectionIdManager& CConnectionIdManager::Get()
{
	return g_connectionIdManager;
}

SConnectionId CConnectionIdManager::Allocate()
{
	SConnectionId id;
	CryAutoLock<CIGCriticalSection> lock(m_lock, "struct SConnectionId __cdecl CConnectionIdManager::Allocate(void)");

	if (m_freeIndicesCount != 0)
	{
		const uint32_t index = m_freeIndices[--m_freeIndicesCount];
		id.m_index = index;
		id.m_salt = m_salts[index];
	}
	else if (m_nextIndexToAllocate < SConnectionId::MAX_IDS)
	{
		const uint32_t index = m_nextIndexToAllocate++;
		id.m_index = index;
		id.m_salt = m_salts[index];
	}
	else
	{
		CryFatalError("CConnectionIdManager: ran out of indices for connection ids");
	}

	if (id.m_index >= SConnectionId::NUM_RESERVED_IDS && id.m_index < SConnectionId::MAX_IDS)
	{
		_InterlockedIncrement(reinterpret_cast<volatile long*>(&m_indexReferences[id.m_index]));
	}

	return id;
}

void CConnectionIdManager::Release(const SConnectionId& id)
{
	const uint32_t index = id.m_index;
	if (index < SConnectionId::MAX_IDS)
	{
		CRY_ASSERT_MESSAGE(index >= SConnectionId::NUM_RESERVED_IDS, "Reserved connection Id (%u) should not be released", index);
		CryAutoLock<CIGCriticalSection> lock(m_lock, "void __cdecl CConnectionIdManager::Release(const struct SConnectionId &)");
		if (id.m_salt == m_salts[index])
		{
			m_salts[index] = (m_salts[index] + 1) & 0x3FFFFu;
			if (m_freeIndicesCount < SConnectionId::MAX_IDS)
			{
				m_freeIndices[m_freeIndicesCount++] = index;
			}
			else
			{
				CryFatalError("Free connection Ids overflowed (%zu)", static_cast<size_t>(SConnectionId::MAX_IDS));
			}
		}
	}
}

void CConnectionIdManager::AddReference(const SConnectionId& id)
{
	if (id.m_index >= SConnectionId::NUM_RESERVED_IDS && id.m_index < SConnectionId::MAX_IDS)
	{
		_InterlockedIncrement(reinterpret_cast<volatile long*>(&m_indexReferences[id.m_index]));
	}
}

void CConnectionIdManager::ReleaseReference(const SConnectionId& id)
{
	if (id.m_index >= SConnectionId::NUM_RESERVED_IDS && id.m_index < SConnectionId::MAX_IDS)
	{
		if (_InterlockedExchangeAdd(reinterpret_cast<volatile long*>(&m_indexReferences[id.m_index]), -1) == 1)
		{
			Release(id);
		}
	}
}
