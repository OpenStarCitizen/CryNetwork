#pragma once

#include <cstdint>
#include <vector>

#include "Replication/ReplicatedEntityLookupId.h"

class CReplicatedEntityLookupIdManager
{
public:
	static constexpr size_t kMaxLookupIds = 0xFFFFFFu;

	CReplicatedEntityLookupIdManager();

	SReplicatedEntityLookupId Allocate();
	void Release(SReplicatedEntityLookupId lookupId);

private:
	std::vector<uint32_t> m_freeIndices;
	std::vector<uint32_t> m_salts;
};
