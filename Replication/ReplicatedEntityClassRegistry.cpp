#include "StdAfx.h"
#include "ReplicatedEntityClassRegistry.h"

#include <algorithm>
#include <utility>

#include "CigProfiling/CigProfile.h"
#include "CigServices/ICIGServices.h"
#include "CigServices/IEntityClassService.h"
#include "CigTrace/CigTrace.h"
#include "CryCore/CStringHash.h"
#include "CryEntitySystem/IAttachableComponent.h"
#include "CryEntitySystem/IEntityClass.h"
#include "CryEntitySystem/IEntityComponent.h"
#include "CryEntitySystem/IEntitySystem.h"
#include "CrySystem/IDataCore.h"
#include "CrySystem/ISystem.h"
#include "CrySystem/ITagDatabase.h"
#include "Metrics/EntityStreamingMetrics.h"
#include "TempAllocator/TempAllocator.h"

SReplicatedEntityClass::SReplicatedEntityClass(
	const CryGUID& guid,
	uint32_t guidCRC,
	EItemType itemType,
	EItemSubType itemSubType,
	CryStringT<char> className,
	std::vector<uint32_t>&& tags,
	std::vector<uint32_t>&& components)
	: m_guid(guid)
	, m_guidCRC(guidCRC)
	, m_itemType(itemType)
	, m_itemSubType(itemSubType)
	, m_className(std::move(className))
	, m_tags(std::move(tags))
	, m_components(std::move(components))
	, m_metricsEntityCategoryFlagsComponents(0)
	, m_componentFlags(EComponentFlags::None)
	, m_instanceCount(0)
{
	std::sort(m_components.begin(), m_components.end());
	m_metricsEntityCategoryFlagsComponents = Metrics::GetEntityCategoryFlagsFromComponents(m_components.data(), m_components.size());

	struct SComponentFlags
	{
		uint32_t m_hashId;
		EComponentFlags m_flags;
	};

	static const SComponentFlags componentFlags[] = {
		{ CStringHash("EntityComponentObjectContainer").m_hash, EComponentFlags::ObjectContainer },
		{ CStringHash("StreamingObjectContainer").m_hash, EComponentFlags::StreamingObjectContainer },
	};

	for (const SComponentFlags& entry : componentFlags)
	{
		if (std::binary_search(m_components.begin(), m_components.end(), entry.m_hashId))
		{
			m_componentFlags = static_cast<EComponentFlags>(m_componentFlags | entry.m_flags);
		}
	}
}

CReplicatedEntityClassRegistry CReplicatedEntityClassRegistry::m_sInstance;

CReplicatedEntityClassRegistry::CReplicatedEntityClassRegistry()
	: m_status(EStatus::Uninitialized)
	, m_undefinedRecord(CryGUID::Null(), 0, EItemType::UNDEFINED, EItemSubType::UNDEFINED, CryStringT<char>("UNKNOWN ENTITY CLASS"), std::vector<uint32_t>(), std::vector<uint32_t>())
{
}

CReplicatedEntityClassRegistry& CReplicatedEntityClassRegistry::Get()
{
	return m_sInstance;
}

bool CReplicatedEntityClassRegistry::AsyncFetchEntityClasses()
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

	if (gEnv == nullptr || gEnv->pEntitySystem == nullptr)
	{
		return false;
	}

	IEntityClassRegistry* pClassRegistry = gEnv->pEntitySystem->GetClassRegistry();
	if (pClassRegistry == nullptr || !m_status || m_status.GetSuccess() != EStatus::Uninitialized)
	{
		return false;
	}

	m_status = EStatus::Pending;

	pClassRegistry->VisitAllEntityClasses([this](const IEntityClass* pClass) -> bool
	{
		if (pClass == nullptr)
		{
			return true;
		}

		EItemType itemType = EItemType::UNDEFINED;
		EItemSubType itemSubType = EItemSubType::UNDEFINED;

		if (const SAttachableComponentParams* pAttachableParams = pClass->FindComponentParams<SAttachableComponentParams>())
		{
			itemType = pAttachableParams->m_itemType;
			itemSubType = pAttachableParams->m_itemSubType;
		}

		std::vector<uint32_t> tags;
		if (gEnv->pTagDatabase != nullptr)
		{
			const CTagList& tagList = pClass->GetTags();
			tags.reserve(tagList.size());
			for (CTagList::iterator it = tagList.begin(); it != tagList.end(); ++it)
			{
				const STag tag = *it;
				tags.push_back(tag.m_guidHash);
			}
		}

		std::vector<uint32_t> components;
		if (IEntityComponentSystem* pEntityComponentSystem = gEnv->pEntityComponentSystem)
		{
			const IEntityClass::TComponentVector& classComponents = pClass->GetComponents();
			components.reserve(classComponents.size());
			for (const IEntityClass::SComponentEntry& compEntry : classComponents)
			{
				components.push_back(pEntityComponentSystem->GetStringHashFromComponentId(compEntry.m_componentTypeIndex));
			}
		}

		m_mapClassNameToCRC.try_emplace(CryStringT<char>(pClass->GetName()), pClass->GetGUIDCRC());
		m_records.try_emplace(
			pClass->GetGUIDCRC(),
			pClass->GetGUID(),
			pClass->GetGUIDCRC(),
			itemType,
			itemSubType,
			CryStringT<char>(pClass->GetName()),
			std::move(tags),
			std::move(components));

		return true;
	});

	m_status = EStatus::Installed;
	return true;
}

bool CReplicatedEntityClassRegistry::QueryEntityClassService()
{
	if (!m_status || m_status.GetSuccess() != EStatus::Uninitialized)
	{
		return false;
	}

	m_status = EStatus::Pending;

	IEntityClassService* pEntityClassService = gEnv->pCIGServices->GetInternal()->GetEntityClassService();
	const EntityGraph::SScope scope{ 1, CryStringT<char>() };
	CFuture<CigResult<std::unordered_map<uint32_t, EntityClassService::SEntityClassRecord>, CigError>> future = pEntityClassService->QueryAllEntityClasses(scope);
	future.OnResolved([this](CigResult<std::unordered_map<uint32_t, EntityClassService::SEntityClassRecord>, CigError>&& result)
	{
		if (result)
		{
			cigTrace(
				static_cast<ESeverity>(5),
				{ static_cast<ETraceTag>(222), static_cast<ETraceTag>(50), static_cast<ETraceTag>(150), static_cast<ETraceTag>(153) },
				"QueryEntityClassRegistry Success",
				"Received $$ records",
				STraceScope::GetTraceId(),
				result.GetSuccess().size());

			ProcessEntityClassServiceRecords(std::move(result.GetSuccess()));
			m_status = EStatus::Installed;
		}
		else
		{
			cigTrace(
				static_cast<ESeverity>(4),
				{ static_cast<ETraceTag>(222), static_cast<ETraceTag>(50), static_cast<ETraceTag>(150), static_cast<ETraceTag>(153) },
				"QueryEntityClassRegistry Fail",
				"Error: $$",
				STraceScope::GetTraceId(),
				result.GetError());

			const std::string err = result.GetError().GetMessage();
			m_status = SDisconnectionInfo(63001, "%s", err.c_str());
		}
	}).Detach();

	return true;
}

void CReplicatedEntityClassRegistry::ProcessEntityClassServiceRecords(std::unordered_map<uint32_t, EntityClassService::SEntityClassRecord>&& records)
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

	m_records.reserve(records.size());
	m_mapClassNameToCRC.reserve(records.size());

	for (std::pair<const uint32_t, EntityClassService::SEntityClassRecord>& entry : records)
	{
		m_mapClassNameToCRC.try_emplace(entry.second.className, entry.second.guidCRC);
		m_records.try_emplace(
			entry.first,
			entry.second.guid,
			entry.second.guidCRC,
			entry.second.itemType,
			entry.second.itemSubType,
			std::move(entry.second.className),
			std::move(entry.second.tags),
			std::move(entry.second.components));
	}
}

const SReplicatedEntityClass& CReplicatedEntityClassRegistry::LookupClassRecord(uint32_t classCrc) const
{
	const std::unordered_map<uint32_t, SReplicatedEntityClass>::const_iterator it = m_records.find(classCrc);
	if (it == m_records.end())
	{
		return m_undefinedRecord;
	}
	return it->second;
}

void CReplicatedEntityClassRegistry::NetDump(const eastl::span<uint32_t>& filterCRCs) const
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

	CryLogAlways("==========================================================================");
	CryLogAlways("[NetDumpReplicatedEntityClassRegistry] Start");
	CryLogAlways("==========================================================================");
	CryLogAlways("Found %zu defined classes", m_records.size());
	CryLogAlways("Found %5u of undefined class", m_undefinedRecord.m_instanceCount);

	if (!filterCRCs.empty())
	{
		for (const uint32_t crc : filterCRCs)
		{
			const std::unordered_map<uint32_t, SReplicatedEntityClass>::const_iterator it = m_records.find(crc);
			if (it == m_records.end())
			{
				CryLogAlways("  Provided CRC could not be found (CRC=%10u)", crc);
			}
			else
			{
				CryLogAlways("  %5u of defined class %s", it->second.m_instanceCount, it->second.m_className.c_str());
			}
		}
	}
	else
	{
		std::vector<SReplicatedEntityClass, TempAllocator<SReplicatedEntityClass>> sortedRecords;
		sortedRecords.reserve(m_records.size());
		for (const std::pair<const uint32_t, SReplicatedEntityClass>& entry : m_records)
		{
			sortedRecords.emplace_back(entry.second);
		}

		std::sort(
			sortedRecords.begin(),
			sortedRecords.end(),
			[](const SReplicatedEntityClass& lhs, const SReplicatedEntityClass& rhs) -> bool
			{
				return lhs.m_instanceCount > rhs.m_instanceCount;
			});

		for (const SReplicatedEntityClass& record : sortedRecords)
		{
			CryLogAlways("  %5u of defined class %s (CRC=%10u)", record.m_instanceCount, record.m_className.c_str(), record.m_guidCRC);
		}
	}

	CryLogAlways("==========================================================================");
	CryLogAlways("[NetDumpReplicatedEntityClassRegistry] End");
	CryLogAlways("==========================================================================");
}

const SReplicatedEntityClass& CReplicatedEntityClassRegistry::DebugFindClassByName(const char* szName) const
{
	const cig::phmap_adapter::node_hash_map<CryStringT<char>, uint32_t, cig::hash<CryStringT<char>>, cig::equal_to<CryStringT<char>>, eastl::allocator>::const_iterator it = m_mapClassNameToCRC.find(CryStringT<char>(szName));
	if (it == m_mapClassNameToCRC.end())
	{
		return m_undefinedRecord;
	}
	return m_records.at(it->second);
}
