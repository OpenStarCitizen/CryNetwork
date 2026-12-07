#pragma once

#include <cstdint>
#include <memory>
#include <optional>

#include <EASTL/vector.h>
#include <CigCommon/Function/CigFixedSizeFunction.h>
#include <CigCommon/Memory/CigPODWeakPtr.h>
#include <CryCore/Containers/phmap_adapter.h>
#include <CryCore/EntityId.h>
#include <CryCore/StartupConfig/StartupConfig.h>
#include <CryCore/String/CryString.h>
#include <CryNetwork/SuperGUID.h>
#include <CrySystem/IJobManager.h>
#include <CryThreading/CigRWLock.h>
#include <CryUtils/CFuture.h>

class CFunctorQueue;
class CReplicatedEntity;
class CReplicationModel;
struct IReplicationView;

struct STerritoryManagerConfig : public StartupConfig::IConfig
{
public:
	StartupConfig::SValue<const char*> default_config_file;
	StartupConfig::SValue<bool> seed_configuration;
	StartupConfig::SValue<int> fallback_territory_mode;
	StartupConfig::SValue<bool> enable_territory_usage_tracking;
	StartupConfig::SValue<int> server_meshing_mode;

private:
	explicit STerritoryManagerConfig(StartupConfig::IConfigManager* pManager);
	friend struct StartupConfig::SAutoRegisterConfig<STerritoryManagerConfig>;
	friend class ICigStartupConfig;
};

class CTerritoryManager
{
public:
	enum class EMeshingMode : int8_t
	{
		Static = 0,
		QuasiDynamic = 2,
	};

	enum class ETerritoryMode : int8_t
	{
		ConfigurationFile = 1,
		SolarSystems = 2,
		SystemChildUnstreamableZoneHosts = 3,
		PlanetsAndMoons = 4,
		ZoneHosts = 5,
	};

	enum class EInitByConfigFileError : int8_t
	{
		FailedParsingConfigString = 0,
		FailedOpeningFile = 1,
	};

	enum class EInitByConfigServiceResult : int8_t
	{
		Success = 0,
		Failed = 1,
		FailedConfigNotFound = 2,
	};

	struct STerritory
	{
		STerritory() = default;
		STerritory(STerritory&& other) noexcept;
		STerritory& operator=(STerritory&& other) noexcept;
		~STerritory() = default;

		STerritory(const STerritory&) = delete;
		STerritory& operator=(const STerritory&) = delete;

		CIGRWLock m_governingViewLock;
		std::weak_ptr<IReplicationView> m_pGoverningView;
		CryStringT<char> m_name;
		eastl::vector<CigPODWeakPtr<const CReplicatedEntity>> m_roots;
		uint16_t m_territoryIndex = 0xFFFF;
		bool m_isInUse = false;
	};

	struct SStreamingGroupData
	{
		SStreamingGroupData() = default;
		SStreamingGroupData(SStreamingGroupData&& other) noexcept = default;
		SStreamingGroupData& operator=(SStreamingGroupData&& other) noexcept = default;
		~SStreamingGroupData() = default;

		CSuperGUID m_superGUID;
		uint32_t m_locationId = 0;
		EntityId m_entityId;
		CryStringT<char> m_name;
		uint16_t m_territoryIndex = 0;
	};

	struct SPendingConfig
	{
		SPendingConfig() = default;
		SPendingConfig(SPendingConfig&& other) noexcept = default;
		SPendingConfig& operator=(SPendingConfig&& other) noexcept = default;
		~SPendingConfig() = default;

		eastl::vector<STerritory> m_pendingTerritories;
		eastl::vector<SStreamingGroupData> m_pendingStreamingGroups;
	};

	struct SViewAssignmentResult
	{
		std::weak_ptr<IReplicationView> m_pGoverningView;
		bool m_success = false;
	};

	CTerritoryManager(CReplicationModel* pModel, CFunctorQueue& modelFunctorQueue, CigFixedSizeFunction<8, 0, void(unsigned int)>&& onTerritoriesSetupFinished);
	~CTerritoryManager();

	uint16_t FindTerritoryOfEntity(CigPODWeakPtr<const CReplicatedEntity> pRepEnt) const;
	void OnReplicationRootAdded(CigPODWeakPtr<const CReplicatedEntity> pRepEnt);
	void SetTerritoryInUse(uint16_t territoryIndex);
	void ResetUnusedGoverningViews();
	std::weak_ptr<IReplicationView> GetGoverningViewOfTerritory(uint16_t territoryIndex) const;
	SViewAssignmentResult TrySetAndGetGoverningViewOfTerritory(uint16_t territoryIndex, std::weak_ptr<IReplicationView> pGoverningViewWeak);
	SViewAssignmentResult TrySetAndGetGoverningViewOfTerritory(uint16_t territoryIndex, CigFixedSizeFunction<8, 0, std::weak_ptr<IReplicationView>()>& getGoverningViewFn);
	void OnReplicationViewDisconnected(std::weak_ptr<IReplicationView> pGoverningViewWeak);

	void SetupTerritories(CigPODWeakPtr<const CReplicatedEntity> pRootEnt);
	void NetDumpTerritories() const;
	void NetDumpCurrentTerritory(CigPODWeakPtr<const CReplicatedEntity> pRepEnt) const;
	void NetDumpCurrentTerritoriesConfigurationToFile();

	const eastl::vector<STerritory>& GetTerritories() const { return m_territories; }
	uint16_t GetNumTerritories() const { return static_cast<uint16_t>(m_territories.size()); }

private:
	friend class CDGSAssignmentManager;

	STerritory& CreateTerritory();
	void AddRootToTerritory(STerritory& territory, CigPODWeakPtr<const CReplicatedEntity> pRepEnt);
	bool IsEntityValidTerritoryRoot(CigPODWeakPtr<const CReplicatedEntity> pRepEnt) const;
	void SetupTerritoriesByEntityHierarchy(CigPODWeakPtr<const CReplicatedEntity> pRootEnt);
	void SetupTerritoriesByConfigurationFileStart(CigPODWeakPtr<const CReplicatedEntity> pRootEnt);
	void SetupTerritoriesByConfigurationFileFinish();
	bool InitializeTerritoryConfig(CigPODWeakPtr<const CReplicatedEntity> pRootEnt);
	EInitByConfigServiceResult InitializeTerritoryConfigByService();
	CigResult<CryStringT<char>, EInitByConfigFileError> InitializeTerritoryConfigByFile();
	bool InitializeTerritoryConfigByFallbackMode(CigPODWeakPtr<const CReplicatedEntity> pRootEnt);
	void UpsertConfigToConfigService(CryStringT<char>&& configStr);
	std::optional<SPendingConfig> ParseTerritoryConfigString(const char* data, const char* fileName, int version);
	void WriteCurrentTerritoryConfigurationFile(const char* file);
	void NetDumpTerritory(const STerritory& territory) const;
	void ClearTerritories();

	const STerritoryManagerConfig* m_config;
	CFutureHandle m_resolveEntityGEIDsFuture;
	CFutureHandle m_resolveSuperGUIDsFuture;
	SBackgroundWorkState m_resolveSuperGUIDsWorkState;
	SBackgroundWorkState m_parseTerritoryConfigStringWorkState;
	eastl::vector<STerritory> m_pendingTerritories;
	eastl::vector<SStreamingGroupData> m_pendingStreamingGroups;
	cig::phmap_adapter::node_hash_map<EntityId, uint16_t, cig::hash<EntityId>, cig::equal_to<EntityId>, eastl::allocator> m_unresolvedStreamingGroups;
	uint32_t m_configListenerId;
	bool m_processingConfigReload;
	CReplicationModel* m_pModel;
	CFunctorQueue* m_modelFunctorQueue;
	eastl::vector<STerritory> m_territories;
	CigFixedSizeFunction<8, 0, void(unsigned int)> m_onTerritoriesSetupFinished;
	const EMeshingMode m_meshingMode;
	ETerritoryMode m_territoryMode;
};

inline void CTerritoryManager::SetupTerritories(CigPODWeakPtr<const CReplicatedEntity> pRootEnt)
{
	if (m_territoryMode == ETerritoryMode::ConfigurationFile)
	{
		SetupTerritoriesByConfigurationFileStart(pRootEnt);
	}
	else
	{
		SetupTerritoriesByEntityHierarchy(pRootEnt);
	}
}

inline void CTerritoryManager::NetDumpTerritories() const
{
	CryLogAlways("==========================================================================");
	CryLogAlways("[NetDumpTerritories] Start");
	CryLogAlways("==========================================================================");
	CryLogAlways("Territories [%zu entries]", m_territories.size());
	CryLogAlways("==========================================================================");
	for (const STerritory& territory : m_territories)
	{
		NetDumpTerritory(territory);
	}
	CryLogAlways("==========================================================================");
	CryLogAlways("[NetDumpTerritories] End");
	CryLogAlways("==========================================================================");
}

inline void CTerritoryManager::NetDumpCurrentTerritory(CigPODWeakPtr<const CReplicatedEntity> pRepEnt) const
{
	CryLogAlways("==========================================================================");
	CryLogAlways("[NetDumpCurrentTerritory] Start");
	CryLogAlways("==========================================================================");
	const uint16_t territoryIndex = pRepEnt.IsValid() ? FindTerritoryOfEntity(pRepEnt) : 0xFFFF;
	if (territoryIndex < m_territories.size())
	{
		NetDumpTerritory(m_territories[territoryIndex]);
	}
	else
	{
		CryLogAlways("Territory not found");
	}
	CryLogAlways("==========================================================================");
	CryLogAlways("[NetDumpCurrentTerritory] End");
	CryLogAlways("==========================================================================");
}

inline void CTerritoryManager::NetDumpCurrentTerritoriesConfigurationToFile()
{
	ITimer* pTimer = gEnv->pSystem->GetITimer();
	CTimeValue posixTime;
	pTimer->GetPosixLocal(posixTime);
	CryStackStringT<char, 512> filename;
	filename.Format(
		"territories_%u_%zu_%s.json",
		static_cast<unsigned int>(m_territoryMode),
		m_territories.size(),
		posixTime.Stringify().c_str());
	WriteCurrentTerritoryConfigurationFile(filename.c_str());
}
