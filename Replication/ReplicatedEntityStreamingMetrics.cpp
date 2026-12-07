#include "StdAfx.h"
#include "ReplicatedEntityStreamingMetrics.h"

#include <map>
#include <string>
#include <vector>

#include "CigServices/ICIGServices.h"
#include "CrySystem/ISystem.h"
#include "Metrics/EntityCategoryMetrics.h"
#include "Replication/ReplicatedEntityClassRegistry.h"
#include "StartupConfig/ICigStartupConfig.h"
#include "TempAllocator/TempAllocator.h"

CReplicatedEntityStreamingMetrics* CReplicatedEntityStreamingMetrics::m_sInstance = nullptr;

CReplicatedEntityStreamingMetrics::CReplicatedEntityStreamingMetrics()
	: m_config(&gEnv->pStartupConfig->GetConfig<SServiceConfigMetrics>())
{
	IMetrics* pMetrics = gEnv->pCIGServices->GetMetrics();

	for (int typeIndex = 0; typeIndex < 13; ++typeIndex)
	{
		const char* szTypeName = "NONE";
		if (typeIndex == 12)
		{
			szTypeName = "All";
		}
		else
		{
			switch (1 << typeIndex)
			{
			case 1:
				szTypeName = "Player";
				break;
			case 2:
				szTypeName = "NPC";
				break;
			case 4:
				szTypeName = "Vehicle";
				break;
			case 8:
				szTypeName = "Carryable";
				break;
			case 16:
				szTypeName = "Harvestable";
				break;
			case 32:
				szTypeName = "AIModule";
				break;
			case 64:
				szTypeName = "BoidsGroup";
				break;
			case 128:
				szTypeName = "BoidsAgent";
				break;
			case 256:
				szTypeName = "Debris";
				break;
			case 512:
				szTypeName = "Physics";
				break;
			case 1024:
				szTypeName = "InstancedInterior";
				break;
			case 2048:
				szTypeName = "MissionEntity";
				break;
			default:
				szTypeName = "NONE";
				break;
			}
		}

		for (int categoryIndex = 0; categoryIndex < 5; ++categoryIndex)
		{
			const char* szStreamingName = "UNDEFINED";
			switch (categoryIndex)
			{
			case 0:
				szStreamingName = "Streamable";
				break;
			case 1:
				szStreamingName = "Unstreamable";
				break;
			case 2:
				szStreamingName = "IndependentStreamable";
				break;
			case 3:
				szStreamingName = "OCStreamable";
				break;
			case 4:
				szStreamingName = "OCUnstreamable";
				break;
			default:
				szStreamingName = "UNDEFINED";
				break;
			}

			std::map<std::string, std::string> egLabels;
			egLabels.emplace("target", "eg");
			egLabels.emplace("type", szTypeName);
			egLabels.emplace("streaming", szStreamingName);
			m_perTypeMetrics[typeIndex].pEntityCountEntityGraph[categoryIndex] = pMetrics->CreateGauge(
				static_cast<Metrics::Domain>(15),
				static_cast<Metrics::Metric>(0),
				egLabels,
				"Number of Entities in Replication Layer");

			std::map<std::string, std::string> serverLabels;
			serverLabels.emplace("target", "server");
			serverLabels.emplace("type", szTypeName);
			serverLabels.emplace("streaming", szStreamingName);
			m_perTypeMetrics[typeIndex].pEntityCountReplicatedServer[categoryIndex] = pMetrics->CreateGauge(
				static_cast<Metrics::Domain>(15),
				static_cast<Metrics::Metric>(0),
				serverLabels,
				"Number of Entities in Replication Layer");

			std::map<std::string, std::string> clientLabels;
			clientLabels.emplace("target", "client");
			clientLabels.emplace("type", szTypeName);
			clientLabels.emplace("streaming", szStreamingName);
			m_perTypeMetrics[typeIndex].pEntityCountReplicatedClient[categoryIndex] = pMetrics->CreateGauge(
				static_cast<Metrics::Domain>(15),
				static_cast<Metrics::Metric>(0),
				clientLabels,
				"Number of Entities in Replication Layer");
		}
	}
}

void CReplicatedEntityStreamingMetrics::OnReplicatedEntityBind(CigPODWeakPtr<const CReplicatedEntity> pRepEntity, EHostType remoteHostType)
{
	if (m_config->module_entity_stats.m_value == 0)
	{
		return;
	}

	const Metrics::EEntityStreamingCategory category = Metrics::GetEntityStreamingCategory(pRepEntity->GetFlags());
	if (remoteHostType == EHostType::GameClient)
	{
		ForEachCategory(pRepEntity, [this, category](int index)
		{
			m_perTypeMetrics[index].pEntityCountReplicatedClient[static_cast<size_t>(category)]->Increment();
		});
	}
	else if (remoteHostType == EHostType::GameServer)
	{
		ForEachCategory(pRepEntity, [this, category](int index)
		{
			m_perTypeMetrics[index].pEntityCountReplicatedServer[static_cast<size_t>(category)]->Increment();
		});
	}
}

void CReplicatedEntityStreamingMetrics::OnReplicatedEntityUnbind(CigPODWeakPtr<const CReplicatedEntity> pRepEntity, EHostType remoteHostType)
{
	if (m_config->module_entity_stats.m_value == 0)
	{
		return;
	}

	const Metrics::EEntityStreamingCategory category = Metrics::GetEntityStreamingCategory(pRepEntity->GetFlags());
	if (remoteHostType == EHostType::GameClient)
	{
		ForEachCategory(pRepEntity, [this, category](int index)
		{
			m_perTypeMetrics[index].pEntityCountReplicatedClient[static_cast<size_t>(category)]->Decrement();
		});
	}
	else if (remoteHostType == EHostType::GameServer)
	{
		ForEachCategory(pRepEntity, [this, category](int index)
		{
			m_perTypeMetrics[index].pEntityCountReplicatedServer[static_cast<size_t>(category)]->Decrement();
		});
	}
}

int CReplicatedEntityStreamingMetrics::GetClassCategoryFlags(CReplicatedEntity* pRepEntity)
{
	const SReplicatedEntityClass* pClass = pRepEntity->GetClass();
	int categoryFlags = pClass->m_metricsEntityCategoryFlagsComponents
		| Metrics::GetEntityCategoryFlagsFromEntityClass(pRepEntity->GetFlags(), pClass->m_itemType, pClass->m_itemSubType);

	if (pClass->m_components.empty())
	{
		return categoryFlags;
	}

	std::vector<uint32_t, TempAllocator<uint32_t>> componentHashIds;
	for (const SNetworkBindParams::SComponentInfo& compInfo : pRepEntity->GetComponents())
	{
		componentHashIds.emplace_back(compInfo.m_hashID);
	}

	categoryFlags |= Metrics::GetEntityCategoryFlagsFromComponents(componentHashIds.data(), componentHashIds.size());
	return categoryFlags;
}
