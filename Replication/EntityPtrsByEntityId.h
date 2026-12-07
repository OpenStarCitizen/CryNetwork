#pragma once

#include <cstdint>
#include <type_traits>
#include <vector>
#include <EASTL/span.h>

#include "CryEntitySystem/IEntity.h"
#include "PhmapAdapter/PhmapAdapter.h"
#include "TempAllocator/TempAllocator.h"

template <typename TPtr, size_t TGroupSize = 16>
class CEntityPtrsByEntityId
{
	static_assert((TGroupSize & (TGroupSize - 1)) == 0 && TGroupSize > 0, "TGroupSize must be a positive power of two");

public:
	struct SBatchInsertFailure
	{
		size_t m_batchIndex = 0;
		TPtr m_pTriedToInsert;
		TPtr m_pDuplicate;
	};

private:
	struct SMurmurHash3Finalizer
	{
		size_t operator()(uint64_t key) const
		{
			key ^= key >> 33;
			key *= 0xFF51AFD7ED558CCDuLL;
			key ^= key >> 33;
			key *= 0xC4CEB9FE1A85EC53uLL;
			key ^= key >> 33;
			return static_cast<size_t>(key);
		}
	};

	struct SGroup
	{
		SGroup()
			: m_baseIdPlusCountMinusOne(0)
			, m_pointers{}
		{
		}

		SGroup(EntityId entityId)
			: m_baseIdPlusCountMinusOne(entityId.m_value & ~(static_cast<uint64_t>(TGroupSize) - 1u))
			, m_pointers{}
		{
		}

		uint64_t m_baseIdPlusCountMinusOne;
		TPtr m_pointers[TGroupSize];
	};

	struct SHasher
	{
		using is_transparent = void;

		size_t operator()(const SGroup& group) const
		{
			return SMurmurHash3Finalizer()(group.m_baseIdPlusCountMinusOne / TGroupSize);
		}

		size_t operator()(const EntityId& entityId) const
		{
			return SMurmurHash3Finalizer()(entityId.m_value / TGroupSize);
		}
	};

	struct SEquality
	{
		using is_transparent = void;

		bool operator()(const SGroup& lhs, const SGroup& rhs) const
		{
			return (lhs.m_baseIdPlusCountMinusOne / TGroupSize) == (rhs.m_baseIdPlusCountMinusOne / TGroupSize);
		}

		bool operator()(const SGroup& lhs, const EntityId& rhs) const
		{
			return (lhs.m_baseIdPlusCountMinusOne / TGroupSize) == (rhs.m_value / TGroupSize);
		}

		bool operator()(const EntityId& lhs, const SGroup& rhs) const
		{
			return (lhs.m_value / TGroupSize) == (rhs.m_baseIdPlusCountMinusOne / TGroupSize);
		}
	};

	using TGroupSet = cig::phmap_adapter::flat_hash_set<SGroup, SHasher, SEquality, eastl::allocator>;

public:
	CEntityPtrsByEntityId()
		: m_size(0)
	{
	}

	void Reserve(size_t count)
	{
		m_set.reserve((count + TGroupSize - 1) / TGroupSize);
	}

	void Clear()
	{
		m_set.clear();
		m_size = 0;
	}

	size_t Size() const
	{
		return m_size;
	}

	float LoadFactor() const
	{
		return m_set.load_factor();
	}

	TPtr Find(EntityId entityId) const
	{
		const typename TGroupSet::const_iterator it = m_set.find(entityId);
		if (it == m_set.end())
		{
			return TPtr();
		}
		return it->m_pointers[entityId.m_value % TGroupSize];
	}

	TPtr Insert(const TPtr& ptr)
	{
		if (!ptr.IsValid())
		{
			return TPtr();
		}

		const EntityId entityId = ptr->GetEntityId();
		const std::pair<typename TGroupSet::iterator, bool> insertResult = m_set.emplace(entityId);
		SGroup& group = const_cast<SGroup&>(*insertResult.first);
		TPtr& slot = group.m_pointers[entityId.m_value % TGroupSize];
		if (slot.IsValid())
		{
			return slot;
		}

		slot = ptr;
		++m_size;
		if (!insertResult.second)
		{
			++group.m_baseIdPlusCountMinusOne;
		}
		return TPtr();
	}

	std::vector<SBatchInsertFailure, TempAllocator<SBatchInsertFailure>> BatchInsert(const eastl::span<TPtr>& entities)
	{
		std::vector<SBatchInsertFailure, TempAllocator<SBatchInsertFailure>> failures;

		typename TGroupSet::iterator cachedIt = m_set.end();
		uint64_t cachedGroupId = 0;
		bool insertedGroup = false;

		const size_t count = entities.size();
		for (size_t i = 0; i < count; ++i)
		{
			const TPtr ptr = entities[i];
			if (!ptr.IsValid())
			{
				failures.emplace_back(SBatchInsertFailure{ i, TPtr(), TPtr() });
				continue;
			}

			const EntityId entityId = ptr->GetEntityId();
			const uint64_t groupId = entityId.m_value / TGroupSize;
			if (groupId != cachedGroupId || cachedIt == m_set.end())
			{
				cachedGroupId = groupId;
				const std::pair<typename TGroupSet::iterator, bool> insertResult = m_set.emplace(entityId);
				cachedIt = insertResult.first;
				insertedGroup = insertResult.second;
			}
			else
			{
				insertedGroup = false;
			}

			SGroup& group = const_cast<SGroup&>(*cachedIt);
			TPtr& slot = group.m_pointers[entityId.m_value % TGroupSize];
			if (slot.IsValid())
			{
				failures.emplace_back(SBatchInsertFailure{ i, ptr, slot });
			}
			else
			{
				slot = ptr;
				++m_size;
				if (!insertedGroup)
				{
					++group.m_baseIdPlusCountMinusOne;
				}
			}
		}

		return failures;
	}

	void Erase(const TPtr& ptr)
	{
		if (!ptr.IsValid())
		{
			return;
		}

		const EntityId entityId = ptr->GetEntityId();
		const typename TGroupSet::iterator it = m_set.find(entityId);
		if (it == m_set.end())
		{
			return;
		}

		SGroup& group = const_cast<SGroup&>(*it);
		TPtr& slot = group.m_pointers[entityId.m_value % TGroupSize];
		if (slot.IsValid() && slot == ptr)
		{
			slot = TPtr();
			--m_size;
			if ((group.m_baseIdPlusCountMinusOne % TGroupSize) != 0)
			{
				--group.m_baseIdPlusCountMinusOne;
			}
			else
			{
				m_set.erase(it);
			}
		}
	}

	void BatchErase(const eastl::span<TPtr>& entities)
	{
		typename TGroupSet::iterator cachedIt = m_set.end();
		uint64_t cachedGroupId = 0;

		for (const TPtr ptr : entities)
		{
			if (!ptr.IsValid())
			{
				continue;
			}

			const EntityId entityId = ptr->GetEntityId();
			const uint64_t groupId = entityId.m_value / TGroupSize;
			if (groupId != cachedGroupId || cachedIt == m_set.end())
			{
				cachedGroupId = groupId;
				cachedIt = m_set.find(entityId);
			}

			if (cachedIt == m_set.end())
			{
				continue;
			}

			SGroup& group = const_cast<SGroup&>(*cachedIt);
			TPtr& slot = group.m_pointers[entityId.m_value % TGroupSize];
			if (slot.IsValid() && slot == ptr)
			{
				slot = TPtr();
				--m_size;
				if ((group.m_baseIdPlusCountMinusOne % TGroupSize) != 0)
				{
					--group.m_baseIdPlusCountMinusOne;
				}
				else
				{
					m_set.erase(cachedIt);
					cachedIt = m_set.end();
				}
			}
		}
	}

private:
	TGroupSet m_set;
	size_t m_size;
};
