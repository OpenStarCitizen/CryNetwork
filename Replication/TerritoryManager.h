#pragma once

#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <utility>
#include <unordered_map>
#include <vector>
#include <CigBitSet.h>
#include <CigCommon/Memory/CigPODWeakPtr.h>
#include <CryCore/EntityId.h>
#include <CryCore/String/CryString.h>
#include <CryUtils/CFuture.h>
#include "Replication/Enums/ETerritoryMode.h"
#include "Replication/Structs/SPendingConfig.h"
#include "Replication/Structs/STerritoryManagerConfig.h"

class CFunctorQueue;
class CReplicatedEntity;
class CReplicationModel;
class CTerritoryCallbacks;
struct IReplicationView;

class CTerritoryManager
{
public:
	using Entity = CigPODWeakPtr<const CReplicatedEntity>;
	using ETerritoryMode = cig::territory::ETerritoryMode;
	using SPendingConfig = cig::territory::SPendingConfig;
	using STerritory = cig::territory::STerritory;

	CTerritoryManager(CReplicationModel* model, CFunctorQueue& queue);
	~CTerritoryManager();
	void SetupTerritories(Entity root);
	bool IsSetupFinished() const { return m_ready; }
	uint16_t FindTerritoryOfEntity(Entity entity) const;
	uint16_t OnReplicationRootAdded(Entity root);
	void ResetUsage();
	void ResetUnusedGoverningViews();
	std::weak_ptr<IReplicationView> GetGoverningViewOfTerritory(uint16_t index) const;
	std::weak_ptr<IReplicationView> RequestGoverningView(uint16_t index, const CCigBitSet<1024>* replicas);
	const std::vector<STerritory>& GetTerritories() const { return m_active.territories; }
	void NetDumpTerritories() const;
	void NetDumpCurrentTerritory(Entity entity) const;
	void NetDumpCurrentTerritoriesConfigurationToFile();

private:
	std::optional<SPendingConfig> Parse(const char* data, const char* source) const;
	void Resolve(SPendingConfig&& config);
	void Generate(Entity root);
	using RuntimeMetadata = std::unordered_map<uint64_t, std::pair<std::string, std::string>>;
	void PrepareRuntime(SPendingConfig&& config, std::vector<EntityId>&& ids);
	void Install(SPendingConfig&& config, std::vector<EntityId>&& ids, const RuntimeMetadata& metadata);
	void ClearTerritories();
	void BindRoot(Entity root, size_t group);
	uint16_t AppendRuntime(Entity root, const std::pair<std::string, std::string>* metadata);
	void UpsertConfigToConfigService(CryStringT<char>&& configStr);
	void NetDumpTerritory(uint16_t index) const;

	const STerritoryManagerConfig& m_config;
	CReplicationModel& m_model;
	std::shared_ptr<CTerritoryCallbacks> m_callbacks;
	CFutureHandle m_exportFuture;
	CFutureHandle m_resolveFuture;
	CFutureHandle m_runtimeFuture;
	uint32_t m_listener = 0;
	uint64_t m_generation = 0;
	bool m_ready = false;
	ETerritoryMode m_mode = ETerritoryMode::None;
	SPendingConfig m_active;
	std::vector<EntityId> m_groupIds;
	std::vector<Entity> m_roots;
	std::unordered_map<uint64_t, size_t> m_groupsById;
	std::vector<Entity> m_runtimeRoots;
	mutable std::mutex m_cacheMutex;
	mutable std::vector<Entity> m_cachedRoots;
};
