#include "StdAfx.h"
#include "ReplicatedEntityLookupIdManager.h"

#include <algorithm>

#include "CigTrace/CigTrace.h"

CReplicatedEntityLookupIdManager::CReplicatedEntityLookupIdManager()
{
	m_freeIndices.reserve(0x20000);
	m_salts.reserve(0x20000);
}

SReplicatedEntityLookupId CReplicatedEntityLookupIdManager::Allocate()
{
	if (m_freeIndices.empty())
	{
		const size_t index = m_salts.size();
		if (index >= kMaxLookupIds)
		{
			cigTrace(
				static_cast<ESeverity>(2),
				{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144) },
				"Ran Out Of Lookup Ids",
				"CReplicatedEntityLookupIdManager ran out of indices - either ids are being leaked or need to increase kMaxLookupIds ($$)",
				STraceScope::GetTraceId(),
				kMaxLookupIds);
			return SReplicatedEntityLookupId::INVALID_LOOKUPID;
		}

		m_salts.push_back(0);
		return SReplicatedEntityLookupId(static_cast<uint32_t>(index), 0);
	}

	const uint32_t freeIndex = m_freeIndices.back() & 0xFFFFFFu;
	m_freeIndices.pop_back();
	return SReplicatedEntityLookupId(freeIndex, static_cast<uint8_t>(m_salts[freeIndex]));
}

void CReplicatedEntityLookupIdManager::Release(SReplicatedEntityLookupId lookupId)
{
	const uint32_t index = lookupId.m_index;
	if (index == 0xFFFFFFu)
	{
		return;
	}

	if (index >= m_salts.size())
	{
		cigTrace(
			static_cast<ESeverity>(2),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144) },
			"Lookup Id Out Of Range",
			"Index out of range. Index = [$$], Array size [$$]",
			STraceScope::GetTraceId(),
			index,
			m_salts.size());
		return;
	}

	if (lookupId.m_salt != m_salts[index])
	{
		return;
	}

	m_salts[index] = static_cast<uint8_t>(m_salts[index] + 1);

	if (m_freeIndices.size() >= kMaxLookupIds)
	{
		cigTrace(
			static_cast<ESeverity>(2),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144) },
			"Too Many Free Lookup Ids",
			"Too many free indices for lookup ids ($$/$$)",
			STraceScope::GetTraceId(),
			m_freeIndices.size(),
			kMaxLookupIds);

		std::sort(m_freeIndices.begin(), m_freeIndices.end());
		m_freeIndices.erase(std::unique(m_freeIndices.begin(), m_freeIndices.end()), m_freeIndices.end());
	}

	if (m_freeIndices.size() < kMaxLookupIds)
	{
		m_freeIndices.push_back(index);
	}
}
