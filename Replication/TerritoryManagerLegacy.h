#pragma once

#include <cstdint>
#include <memory>
#include <vector>

#include <EASTL/vector.h>
#include <CigCommon/Memory/CigPODWeakPtr.h>
#include <CryCore/Containers/phmap_adapter.h>
#include <CryCore/EntityId.h>
#include <CryCore/StartupConfig/StartupConfig.h>
#include <CryCore/String/CryFixedString.h>
#include <CryCore/String/CryString.h>
#include <CryNetwork/SuperGUID.h>
#include <CryThreading/CigCriticalSection.h>
#include <CryUtils/CFuture.h>
#include <CryUtils/CigError.h>

class CReplicatedEntity;
class CReplicationModel;
struct IReplicationView;

struct STerritoryManagerLegacyConfig : public StartupConfig::IConfig
{
public:
	StartupConfig::SValue<bool> isolate_solar_systems;
	StartupConfig::SValue<bool> use_static_assignment;
	StartupConfig::SValue<const char*> default_config_file;
	StartupConfig::SValue<bool> seed_configuration;

private:
	explicit STerritoryManagerLegacyConfig(StartupConfig::IConfigManager* pManager);
	friend struct StartupConfig::SAutoRegisterConfig<STerritoryManagerLegacyConfig>;
	friend class ICigStartupConfig;
};

class CTerritoryManagerLegacy
{
public:
	enum class ETerritoryMode : int8_t
	{
		Disabled = 0,
		ConfigurationFile = 1,
		SolarSystem = 2,
		UnstreamableZoneHosts = 3,
		PlanetsAndMoons = 4,
		ZoneHosts = 5,
	};

	struct SStreamingGroupData
	{
		SStreamingGroupData() = default;
		SStreamingGroupData(const SStreamingGroupData&) = default;
		SStreamingGroupData(SStreamingGroupData&& other) noexcept = default;
		SStreamingGroupData& operator=(const SStreamingGroupData&) = default;
		SStreamingGroupData& operator=(SStreamingGroupData&& other) noexcept = default;
		~SStreamingGroupData() = default;

		CSuperGUID m_superGUID;
		uint32_t m_locationId = 0;
		EntityId m_entityId;
		CryStringT<char> m_name;
		int m_groupIndex = 0;
		bool m_resolved = false;
	};

	struct STerritory
	{
		std::weak_ptr<IReplicationView> m_pWeakServerView;
		uint16_t m_index = 0xFFFF;
	};

	struct STerritoryGroup
	{
		STerritoryGroup() = default;
		STerritoryGroup(const STerritoryGroup&) = default;
		STerritoryGroup(STerritoryGroup&& other) noexcept = default;
		STerritoryGroup& operator=(const STerritoryGroup&) = default;
		STerritoryGroup& operator=(STerritoryGroup&& other) noexcept = default;
		~STerritoryGroup() = default;

		std::weak_ptr<IReplicationView> m_pServerView;
		CryStringT<char> m_name;
		CryStringT<char> m_fleetUnitClaimLabel;
		EntityId m_solarSystemRoot;
		float m_totalWeight = 0.0f;
		std::vector<EntityId> m_territories;
		bool m_wasEverAssigned = false;
	};

	struct STerritoryConfig
	{
		eastl::vector<STerritoryGroup> m_territoryGroups;
		eastl::vector<SStreamingGroupData> m_streamingGroups;
	};

	CTerritoryManagerLegacy(CReplicationModel* pModel, ETerritoryMode initialMode);
	~CTerritoryManagerLegacy();

	void OnSubscription(std::shared_ptr<IReplicationView> pView);
	void OnReadyForStreaming(std::shared_ptr<IReplicationView> pView);
	void OnGameServerUnsubscription(std::shared_ptr<IReplicationView> pServerView);
	bool ShouldAssignAuthority(std::shared_ptr<IReplicationView> pNewAuthorityView, CigPODWeakPtr<const CReplicatedEntity> pReplicatedEntity);
	std::weak_ptr<IReplicationView> GetTerritoryServerViewForEntity(CigPODWeakPtr<const CReplicatedEntity> pReplicatedEntity);
	unsigned int GetTerritoryServerConnectionIndexForEntity(CigPODWeakPtr<const CReplicatedEntity> pReplicatedEntity);
	void SetupTerritories(int numGroups, bool deferFinalize);
	bool GetTerritoryNameForView(std::shared_ptr<IReplicationView> pView, CryStackStringT<char, 512>& outName) const;
	void NetDumpTerritories();
	void NetDumpCurrentTerritory(EntityId entityId);
	CFuture<CigOptionalErrorResult<CigError>> NetDumpCurrentConfigurationToFile();
	CFuture<CigOptionalErrorResult<CigError>> NetDumpCurrentTerritoriesConfigurationToFile();

private:
	friend class CReplicationModel;

	void OnGameServerSubscription(std::shared_ptr<IReplicationView> pServerView);
	bool IsValidTerritoryRoot(CigPODWeakPtr<const CReplicatedEntity> pRepEnt) const;
	EntityId FindTerritoryFromEntity(CigPODWeakPtr<const CReplicatedEntity> pRepEnt) const;
	EntityId FindTerritorySolarSystem(EntityId entityId) const;
	void AssignTerritoryToGroup(EntityId territoryId, STerritoryGroup& group);
	std::weak_ptr<IReplicationView> GetOrAssignTerritoryServerView(EntityId territoryId);
	STerritoryGroup& CreateNewGroup(std::weak_ptr<IReplicationView> pServerView);
	std::weak_ptr<IReplicationView> AssignOrphanTerritoryToGroup(EntityId territoryId);
	bool AssignOrphanGroupToView(std::shared_ptr<IReplicationView> pServerView);
	void AssignGroupToView(STerritoryGroup& group, std::weak_ptr<IReplicationView> pWeakServerView);
	void UpdateTerritoriesLookupFromGroup(const STerritoryGroup& group);
	void UpdateTerritoryLookup(EntityId territoryId, std::weak_ptr<IReplicationView> pWeakServerView);
	void SetupTerritoriesBySolarSystem();
	void SetupTerritoriesByUnstreamableZoneHosts();
	void SetupTerritoriesByValidator();
	void SetupTerritoriesByConfigurationFileStart();
	void SetupTerritoriesByConfigurationFileFinish();
	void FinalizeTerritories();
	void MapTerritoriesToConnectionIndexForServer(std::shared_ptr<IReplicationView> pServerView, unsigned int connectionIndex);
	void AssignPreRegisteredServerViews();
	bool LoadTerritoryConfiguration(const char* data, const char* source);
	CFuture<CigOptionalErrorResult<CigError>> WriteCurrentTerritoryConfigurationFile(const char* file) const;
	void InitializeTerritoryConfigWatch();

	const STerritoryManagerLegacyConfig* m_config;
	CIGCriticalSection m_territoryGroupsLock;
	CIGCriticalSection m_configLock;
	STerritoryConfig m_currentConfig;
	bool m_bConfigInitialized;
	eastl::vector<std::weak_ptr<IReplicationView>> m_preRegisteredServerViews;
	eastl::vector<SStreamingGroupData> m_unresolvedStreamingGroups;
	eastl::vector<STerritoryGroup> m_pendingTerritoryGroups;
	std::vector<EntityId> m_cachedSolarSystemRoots;
	eastl::vector<STerritoryGroup> m_territoryGroups;
	cig::phmap_adapter::node_hash_map<EntityId, STerritory, cig::hash<EntityId>, cig::equal_to<EntityId>, eastl::allocator> m_territories;
	cig::phmap_adapter::node_hash_map<EntityId, float, cig::hash<EntityId>, cig::equal_to<EntityId>, eastl::allocator> m_territoryWeights;
	cig::phmap_adapter::node_hash_map<EntityId, CryStringT<char>, cig::hash<EntityId>, cig::equal_to<EntityId>, eastl::allocator> m_territoryNames;
	eastl::vector<unsigned int> m_authorityMappingVector;
	CReplicationModel* m_pModel;
	ETerritoryMode m_territoryMode;
};

inline CFuture<CigOptionalErrorResult<CigError>> CTerritoryManagerLegacy::NetDumpCurrentTerritoriesConfigurationToFile()
{
	return NetDumpCurrentConfigurationToFile();
}
