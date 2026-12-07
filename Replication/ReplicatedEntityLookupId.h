#pragma once

#include <cstdint>

struct SReplicatedEntityLookupId
{
	static const SReplicatedEntityLookupId INVALID_LOOKUPID;

	SReplicatedEntityLookupId()
		: m_indexAndSalt(0xFFFFFFFFu)
	{
	}

	explicit SReplicatedEntityLookupId(uint32_t indexAndSalt)
		: m_indexAndSalt(indexAndSalt)
	{
	}

	SReplicatedEntityLookupId(uint32_t index, uint8_t salt)
		: m_index(index)
		, m_salt(salt)
	{
	}

	uint32_t GetIndex() const
	{
		return m_index;
	}

	uint8_t GetSalt() const
	{
		return static_cast<uint8_t>(m_salt);
	}

	bool IsValid() const
	{
		return m_indexAndSalt != INVALID_LOOKUPID.m_indexAndSalt;
	}

	bool operator==(const SReplicatedEntityLookupId& other) const
	{
		return m_indexAndSalt == other.m_indexAndSalt;
	}

	bool operator!=(const SReplicatedEntityLookupId& other) const
	{
		return m_indexAndSalt != other.m_indexAndSalt;
	}

	union
	{
		struct
		{
			uint32_t m_index : 24;
			uint32_t m_salt : 8;
		};
		uint32_t m_indexAndSalt;
	};
};
