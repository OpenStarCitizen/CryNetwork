#pragma once

#include <cstdint>

struct SConnectionId
{
	static constexpr uint32_t MAX_IDS = 1024;
	static constexpr uint32_t NUM_RESERVED_IDS = 2;

	union
	{
		struct
		{
			uint32_t m_index : 14;
			uint32_t m_salt : 18;
		};
		uint32_t m_indexAndSalt = 0xFFFFFFFFu;
	};

	bool IsValid() const
	{
		return m_index < MAX_IDS;
	}

	bool IsReserved() const
	{
		return m_index < NUM_RESERVED_IDS;
	}

	bool operator==(const SConnectionId& other) const
	{
		return m_indexAndSalt == other.m_indexAndSalt;
	}

	bool operator!=(const SConnectionId& other) const
	{
		return m_indexAndSalt != other.m_indexAndSalt;
	}
};

class CConnectionIdManager
{
public:
	static CConnectionIdManager& Get();

	SConnectionId Allocate();
	void AddReference(const SConnectionId& id);
	void ReleaseReference(const SConnectionId& id);

private:
	void Release(const SConnectionId& id);

	CIGCriticalSection m_lock;
	uint32_t m_nextIndexToAllocate = SConnectionId::NUM_RESERVED_IDS;
	uint32_t m_freeIndicesCount = 0;
	uint32_t m_freeIndices[SConnectionId::MAX_IDS] = {};
	uint32_t m_salts[SConnectionId::MAX_IDS] = {};
	uint32_t m_indexReferences[SConnectionId::MAX_IDS] = {};
};
