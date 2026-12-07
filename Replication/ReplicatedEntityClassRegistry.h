#pragma once

#include <cstdint>
#include <intrin.h>
#include <unordered_map>
#include <vector>
#include <EASTL/span.h>

#include "CigAssert.h"
#include "CigError/CigResult.h"
#include "CryCore/CryGUID.h"
#include "CryEntitySystem/IItemSystem.h"
#include "CryNetwork/INetwork.h"
#include "CryString/CryString.h"
#include "PhmapAdapter/PhmapAdapter.h"

namespace EntityClassService
{
struct SEntityClassRecord;
}

struct SReplicatedEntityClass
{
	enum EComponentFlags : int
	{
		None = 0,
		ObjectContainer = 0x1,
		StreamingObjectContainer = 0x2,
	};

	SReplicatedEntityClass() = default;
	SReplicatedEntityClass(const SReplicatedEntityClass&) = default;
	SReplicatedEntityClass(SReplicatedEntityClass&&) noexcept = default;
	SReplicatedEntityClass& operator=(const SReplicatedEntityClass&) = default;
	SReplicatedEntityClass& operator=(SReplicatedEntityClass&&) noexcept = default;

	SReplicatedEntityClass(
		const CryGUID& guid,
		uint32_t guidCRC,
		EItemType itemType,
		EItemSubType itemSubType,
		CryStringT<char> className,
		std::vector<uint32_t>&& tags,
		std::vector<uint32_t>&& components);

	const char* GetName() const
	{
		return m_className.c_str();
	}

	uint32_t GetCounterValue() const
	{
		return m_instanceCount;
	}

	void IncrementInstanceCount() const
	{
		_InterlockedIncrement(reinterpret_cast<volatile long*>(&m_instanceCount));
	}

	void DecrementInstanceCount() const
	{
		CRY_ASSERT(GetCounterValue() > 0);
		_InterlockedDecrement(reinterpret_cast<volatile long*>(&m_instanceCount));
	}

	bool HasComponentFlag(EComponentFlags flag) const
	{
		return (m_componentFlags & flag) != 0;
	}

	CryGUID m_guid;
	uint32_t m_guidCRC = 0;
	EItemType m_itemType = EItemType::UNDEFINED;
	EItemSubType m_itemSubType = EItemSubType::UNDEFINED;
	CryStringT<char> m_className;
	std::vector<uint32_t> m_tags;
	std::vector<uint32_t> m_components;
	int m_metricsEntityCategoryFlagsComponents = 0;
	EComponentFlags m_componentFlags = EComponentFlags::None;
	mutable uint32_t m_instanceCount = 0;
};

class CReplicatedEntityClassRegistry
{
public:
	enum EStatus : int
	{
		Uninitialized = 0,
		Pending = 1,
		Installed = 2,
	};

	static CReplicatedEntityClassRegistry& Get();

	bool AsyncFetchEntityClasses();
	bool QueryEntityClassService();

	const SReplicatedEntityClass& LookupClassRecord(uint32_t classCrc) const;
	void NetDump(const eastl::span<uint32_t>& filterCRCs) const;
	const SReplicatedEntityClass& DebugFindClassByName(const char* szName) const;

	const CigResult<EStatus, SDisconnectionInfo>& GetStatus() const
	{
		return m_status;
	}

private:
	CReplicatedEntityClassRegistry();

	void ProcessEntityClassServiceRecords(std::unordered_map<uint32_t, EntityClassService::SEntityClassRecord>&& records);

	static CReplicatedEntityClassRegistry m_sInstance;

	CigResult<EStatus, SDisconnectionInfo> m_status;
	std::unordered_map<uint32_t, SReplicatedEntityClass> m_records;
	SReplicatedEntityClass m_undefinedRecord;
	cig::phmap_adapter::node_hash_map<CryStringT<char>, uint32_t, cig::hash<CryStringT<char>>, cig::equal_to<CryStringT<char>>, eastl::allocator> m_mapClassNameToCRC;
};
