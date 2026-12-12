#include "StdAfx.h"
#include "TerritoryManager.h"

#include <algorithm>
#include <cstdio>
#include <limits>
#include <string>
#include <unordered_set>
#include <utility>
#include <EASTL/vector.h>
#include <CryNetwork/IShardSupervisorService.h>
#include <CryNetwork/IUniverseHierarchyService.h>
#include <CryNetwork/SuperGUID.h>
#include <CrySystem/ICIGServices.h>
#include <CrySystem/IConfigService.h>
#include <CrySystem/IEtcdConfigAdmin.h>
#include <CrySystem/ISystem.h>
#include <CrySystem/Pak/ICryPak.h>
#include "Replication/DGSManager.h"
#include "Replication/ReplicatedEntity.h"
#include "Replication/ReplicatedEntityClassRegistry.h"
#include "Replication/ReplicationModel.h"
#include "Replication/TerritoryConfig.h"
#include "Replication/TerritoryGeneration.h"
#include "Utils/FunctorQueue.h"

STerritoryManagerConfig::STerritoryManagerConfig(StartupConfig::IConfigManager* pManager)
	: StartupConfig::IConfig(pManager, "net_rl", "territories", "Territory Manager settings")
	, default_config_file(this, "default_config_file", "star-services/territories/modified-auto-gen-territories-P2L4.json")
	, seed_configuration(this, "seed_configuration", true)
	, use_config_service_territories(this, "use_config_service_territories", true)
	, use_config_file_territories(this, "use_config_file_territories", true)
	, fallback_mode(this, "fallback_mode", 1)
	, runtime_release_view_on_unused(this, "runtime_release_view_on_unused", true)
	, default_release_view_on_unused(this, "default_release_view_on_unused", true)
	, default_claim_reservation_bias(this, "default_claim_reservation_bias", 0.2f)
	, default_claim_label(this, "default_claim_label", "")
	, default_claim_overload_protection(this, "default_claim_overload_protection", 0)
	, default_claim_require_fresh_dgs(this, "default_claim_require_fresh_dgs", false)
	, runtime_territories_enabled(this, "runtime_territories_enabled", false)
	, runtime_claim_reservation_bias(this, "runtime_claim_reservation_bias", 0.1f)
	, runtime_claim_label(this, "runtime_claim_label", "")
	, runtime_claim_overload_protection(this, "runtime_claim_overload_protection", 0)
	, runtime_claim_require_fresh_dgs(this, "runtime_claim_require_fresh_dgs", false)
	, auto_grid_enabled(this, "auto_grid_enabled", true)
	, generation_claim_bias_entities_per_unit(this, "generation_claim_bias_entities_per_unit", 45000.0f)
	, generation_claim_bias_max(this, "generation_claim_bias_max", 0.9f)
	, auto_bias_target(this, "auto_bias_target", 0.1f)
	, auto_max_join_distance(this, "auto_max_join_distance", 30000.0f)
	, auto_grid_max_box_subdivisions(this, "auto_grid_max_box_subdivisions", 5)
	, auto_grid_max_oct_subdivisions(this, "auto_grid_max_oct_subdivisions", 4)
{
}

StartupConfig::SAutoRegisterConfig<STerritoryManagerConfig> g_AutoRegConfigSTerritoryManagerConfig;

SDGSClaimParams STerritoryManagerConfig::ClaimDefaults(bool runtime) const
{
	SDGSClaimParams params;
	params.label = runtime ? runtime_claim_label.m_value : default_claim_label.m_value;
	params.SetReservation(runtime ? runtime_claim_reservation_bias.m_value : default_claim_reservation_bias.m_value);
	const int protection = runtime ? runtime_claim_overload_protection.m_value : default_claim_overload_protection.m_value;
	if (protection >= 0 && protection <= 2)
	{
		params.protection = static_cast<EDGSClaimOverloadProtection>(protection);
	}
	params.requireFreshDgs = runtime ? runtime_claim_require_fresh_dgs.m_value != 0 : default_claim_require_fresh_dgs.m_value != 0;
	return params;
}

class CTerritoryCallbacks : public std::enable_shared_from_this<CTerritoryCallbacks>
{
public:
	CTerritoryCallbacks(CFunctorQueue& queue, CTerritoryManager& owner) : m_queue(queue), m_owner(&owner) {}

	template<typename TCallback>
	void Push(TCallback&& callback)
	{
		std::lock_guard<std::mutex> lock(m_mutex);
		if (m_owner)
		{
			m_queue.Push([state = shared_from_this(), work = std::move(callback)]() mutable
			{
				if (state->m_owner)
				{
					work(*state->m_owner);
				}
			});
		}
	}

	void Detach()
	{
		std::lock_guard<std::mutex> lock(m_mutex);
		m_owner = nullptr;
	}

private:
	std::mutex m_mutex;
	CFunctorQueue& m_queue;
	CTerritoryManager* m_owner;
};

namespace
{
	using Entity = CTerritoryManager::Entity;
	using namespace cig::territory;

	const char* TerritoryLevel()
	{
		if (IShardSupervisorService* supervisor = gEnv->pCIGServices->GetInternal()->GetShardSupervisorService())
		{
			if (const char* name = supervisor->GetMapName())
			{
				return name;
			}
		}
		ICVar* map = gEnv->pConsole ? gEnv->pConsole->GetCVar("sv_map") : nullptr;
		return map ? map->GetString() : nullptr;
	}

	std::string AbsoluteSuperGUID(const char* text)
	{
		CSuperGUID guid;
		guid.Construct(NET_ROOT_ENTITYID, text);
		if (!guid.IsValid() || guid.GetRelativeToEntityId() != NET_ROOT_ENTITYID)
		{
			return {};
		}
		CryStringT<char> canonical;
		guid.Destruct(canonical);
		return canonical.c_str();
	}

	std::vector<char> ReadTerritoryFile(const char* path)
	{
		FILE* file = gEnv->pCryPak->FOpen(path, "rb", 0);
		if (!file)
		{
			CryLogAlways("[Territories] Failed to open configuration file: %s", path);
			return {};
		}
		gEnv->pCryPak->FSeek(file, 0, SEEK_END);
		const size_t size = gEnv->pCryPak->FTell(file);
		gEnv->pCryPak->FSeek(file, 0, SEEK_SET);
		std::vector<char> buffer;
		if (size > 0 && size < std::numeric_limits<int>::max())
		{
			buffer.resize(size + 1);
			if (gEnv->pCryPak->FReadRaw(buffer.data(), 1u, size, file, __FUNCTION__) != size)
			{
				buffer.clear();
			}
		}
		gEnv->pCryPak->FClose(file);
		if (buffer.empty())
		{
			CryLogAlways("[Territories] Failed to read configuration file: %s", path);
		}
		return buffer;
	}

	bool SkipCandidate(Entity root)
	{
		return root->IsRemoving() || root->CheckModifiersAny(0x2000) || root->CheckFlagsAny(0x80008);
	}

	bool IsMovingGroup(Entity root)
	{
		return root->IsStreamingRoot() && !root->CheckFlagsAny(0x22000) &&
			(!root->GetClass() || static_cast<uint32_t>(root->GetClass()->m_itemType) != 196);
	}

	uint64_t CountTerritoryEntities(Entity root)
	{
		uint64_t count = root->IsUnstreamable() ? 0 : 1;
		root->ForEachChild([&count](Entity child)
		{
			if (!SkipCandidate(child) && !IsMovingGroup(child))
			{
				count += CountTerritoryEntities(child);
			}
		});
		return count;
	}

	void CaptureTerritoryRoots(Entity root, ETerritoryMode mode, bool runtime, size_t parent, bool systemChild,
		std::vector<STerritoryCandidate>& roots, std::vector<EntityId>& ids)
	{
		if (SkipCandidate(root) || IsMovingGroup(root) || (runtime && root->HasModifier(RuntimeTerritory)))
		{
			return;
		}
		const uint32_t type = root->GetEntityClassCRC();
		const bool solar = type == 0x479C0D1Du;
		const bool eligible = root->IsZoneHost() && root->IsReplicationRoot() && root->CheckFlagsAny(0x22000);
		const bool host = eligible && AcceptHost(mode, solar, IsPlanetOrMoon(type, root->GetReplicatedTags()), systemChild);
		const bool member = mode == ETerritoryMode::Auto && parent != SIZE_MAX && root->IsStreamingRoot() &&
			root->IsReplicationRoot() && !root->IsUnstreamable() && type != 0x33CA0CD4u;
		if (host || member)
		{
			const size_t index = roots.size();
			STerritoryCandidate& candidate = roots.emplace_back();
			candidate.name = root->GetName();
			candidate.classCRC = type;
			candidate.parent = parent;
			candidate.gridHost = host;
			candidate.radius = root->GetStreamingGroupRadius().Get();
			const Vec3_tpl<double>& position = root->GetTransform().Get().t;
			candidate.position = {position.x, position.y, position.z};
			ids.push_back(root->GetEntityId());
			if (!host || mode == ETerritoryMode::SolarSystems || (mode == ETerritoryMode::SystemChildUnstreamableZoneHosts && systemChild))
			{
				candidate.count = CountTerritoryEntities(root);
				return;
			}
			parent = index;
		}
		if (parent != SIZE_MAX && !root->IsUnstreamable())
		{
			++roots[parent].count;
		}
		root->ForEachChild([&](Entity child)
		{
			CaptureTerritoryRoots(child, mode, runtime, parent, host && solar, roots, ids);
		});
	}
}

CTerritoryManager::CTerritoryManager(CReplicationModel* model, CFunctorQueue& queue)
	: m_config(gEnv->pStartupConfig->GetConfig<STerritoryManagerConfig>())
	, m_model(*model)
	, m_callbacks(std::make_shared<CTerritoryCallbacks>(queue, *this))
{
}

CTerritoryManager::~CTerritoryManager()
{
	m_callbacks->Detach();
	if (m_listener != 0)
	{
		if (IConfigService* service = gEnv->pCIGServices->GetExternal()->GetConfigService())
		{
			service->RemoveConfigListener(m_listener);
		}
	}
	m_resolveFuture.Cancel();
	m_runtimeFuture.Cancel();
	m_exportFuture.Cancel();
	ClearTerritories();
}

std::optional<CTerritoryManager::SPendingConfig> CTerritoryManager::Parse(const char* data, const char* source) const
{
	json_error_t error{};
	cig::territory::Document document(json_loads(data, 0, &error), json_decref);
	if (!document)
	{
		CryLogAlways("[Territories] Failed to parse configuration '%s' (line:%d): %s", source, error.line, error.text);
		return std::nullopt;
	}
	std::optional<SPendingConfig> parsed = cig::territory::ParseTerritoryConfig(document.get(), TerritoryLevel(),
		m_config.ClaimDefaults(false), m_config.default_release_view_on_unused.m_value != 0, AbsoluteSuperGUID);
	if (!parsed)
	{
		CryLogAlways("[Territories] Invalid territory configuration for the current level: %s", source);
	}
	return parsed;
}

void CTerritoryManager::SetupTerritories(Entity root)
{
	++m_generation;
	m_resolveFuture.Cancel();
	m_runtimeFuture.Cancel();
	bool seed = false;
	if (m_config.use_config_service_territories.m_value)
	{
		if (IConfigService* service = gEnv->pCIGServices->GetExternal()->GetConfigService())
		{
			CigResult<SEtcdConfig, CigError> result = service->GetConfig("network", "territories");
			if (!m_listener)
			{
				m_listener = service->AddConfigListener("network", "territories", true, [callbacks = m_callbacks](const SEtcdConfig& update)
				{
					callbacks->Push([value = update.value](CTerritoryManager& manager)
					{
						if (std::optional<SPendingConfig> config = manager.Parse(value.c_str(), "network/territories"))
						{
							manager.Resolve(std::move(*config));
						}
					});
				});
			}
			if (result)
			{
				const SEtcdConfig& current = result.GetSuccess();
				if (std::optional<SPendingConfig> config = Parse(current.value.c_str(), current.id.c_str()))
				{
					Resolve(std::move(*config));
					return;
				}
			}
			else
			{
				seed = m_config.seed_configuration.m_value && result.GetError().GetErrorCode() == grpc::StatusCode::NOT_FOUND;
			}
		}
	}
	if (m_config.use_config_file_territories.m_value)
	{
		const char* path = m_config.default_config_file.m_value;
		const std::vector<char> data = ReadTerritoryFile(path);
		if (!data.empty())
		{
			if (std::optional<SPendingConfig> config = Parse(data.data(), path))
			{
				if (seed)
				{
					UpsertConfigToConfigService(CryStringT<char>(data.data()));
				}
				Resolve(std::move(*config));
				return;
			}
		}
	}
	Generate(root);
}

void CTerritoryManager::UpsertConfigToConfigService(CryStringT<char>&& configStr)
{
	IEtcdConfigAdmin* admin = gEnv->pCIGServices->GetInternal()->GetConfigServiceAdmin();
	if (!admin)
	{
		CryLogAlways("[Territories] Config service admin not available");
		return;
	}
	SEtcdConfig config;
	config.key = "network";
	config.id = "territories";
	config.value = std::move(configStr);
	config.version = -1;
	SConfigParams params{};
	params.productName = gEnv->szProductName;
	CFuture<CigResult<SEtcdConfigVersion, CigError>> future = admin->UpsertConfig(params, config);
	CFutureHandle handle = future.OnResolved([](CigResult<SEtcdConfigVersion, CigError>&& result)
	{
		if (!result)
		{
			CryLogAlways("[Territories] Failed to seed configuration 'network/territories'");
		}
	});
	handle.Wait(__FUNCTION__);
}

void CTerritoryManager::Resolve(SPendingConfig&& config)
{
	const uint64_t generation = ++m_generation;
	m_resolveFuture.Cancel();
	m_runtimeFuture.Cancel();
	if (config.groups.empty())
	{
		PrepareRuntime(std::move(config), {});
		return;
	}
	IUniverseHierarchyService* hierarchy = gEnv->pCIGServices->GetInternal()->GetUniverseHierarchyService();
	if (!hierarchy)
	{
		CryLogAlways("[Territories] Universe hierarchy service not available");
		if (!m_ready)
		{
			Generate(m_model.ExternalGetRootReplicatedEntity());
		}
		return;
	}
	eastl::vector<IUniverseHierarchyService::SResolveSuperGUIDsRequest> requests;
	for (const cig::territory::SStreamingGroupData& group : config.groups)
	{
		CSuperGUID guid;
		guid.Construct(NET_ROOT_ENTITYID, group.superGUID.c_str());
		IUniverseHierarchyService::SResolveSuperGUIDsRequest request{};
		request.relativeToEntityId = guid.GetRelativeToEntityId();
		request.superGUID = guid.GetGuids();
		request.bIncludeMetadata = false;
		requests.push_back(std::move(request));
	}
	using Response = CigResult<eastl::vector<IUniverseHierarchyService::SResolveSuperGUIDsResponse>, CigError>;
	CFuture<Response> future = hierarchy->ResolveSuperGUIDs(gEnv->GetShardId(), requests, false, 120);
	m_resolveFuture = future.OnResolved([generation, callbacks = m_callbacks, pending = std::make_shared<SPendingConfig>(std::move(config))](Response&& result)
	{
		std::vector<EntityId> ids;
		if (result && result.GetSuccess().size() == pending->groups.size())
		{
			ids.resize(pending->groups.size());
			for (size_t i = 0; i < ids.size(); ++i)
			{
				const IUniverseHierarchyService::SResolveSuperGUIDsResponse& entry = result.GetSuccess()[i];
				if (entry.remainingSuperGUID.empty())
				{
					ids[i] = entry.entityId;
				}
			}
		}
		callbacks->Push([generation, pending, ids = std::move(ids)](CTerritoryManager& manager) mutable
		{
			if (generation != manager.m_generation)
			{
				return;
			}
			if (ids.empty() || std::none_of(ids.begin(), ids.end(), [](EntityId id) { return id.IsValid(); }))
			{
				CryLogAlways("[Territories] Failed to resolve territory streaming groups");
				if (!manager.m_ready)
				{
					manager.Generate(manager.m_model.ExternalGetRootReplicatedEntity());
				}
				return;
			}
			manager.PrepareRuntime(std::move(*pending), std::move(ids));
		});
	});
}

void CTerritoryManager::Generate(Entity root)
{
	const int mode = m_config.fallback_mode.m_value;
	m_mode = mode >= 0 && mode <= 5 ? static_cast<ETerritoryMode>(mode) : ETerritoryMode::None;
	std::vector<cig::territory::STerritoryCandidate> roots;
	std::vector<EntityId> ids;
	if (root.IsValid() && m_mode != ETerritoryMode::None && m_mode != ETerritoryMode::Runtime)
	{
		root->ForEachChild([&](Entity child)
		{
			CaptureTerritoryRoots(child, m_mode, m_config.runtime_territories_enabled.m_value != 0, SIZE_MAX, false, roots, ids);
		});
	}
	const cig::territory::CTerritoryGenerator generator(roots, m_config.generation_claim_bias_entities_per_unit.m_value,
		m_config.generation_claim_bias_max.m_value, m_config.auto_bias_target.m_value, m_config.auto_max_join_distance.m_value,
		m_config.auto_grid_max_box_subdivisions.m_value, m_config.auto_grid_max_oct_subdivisions.m_value);
	SPendingConfig config = generator.Generate(m_config.ClaimDefaults(false), m_config.default_release_view_on_unused.m_value != 0,
		m_mode == ETerritoryMode::Auto, m_config.auto_grid_enabled.m_value != 0);
	if (config.groups.size() != ids.size())
	{
		CryLogAlways("[Territories] Too many territories generated (limit is 65534)");
		return;
	}
	PrepareRuntime(std::move(config), std::move(ids));
}

void CTerritoryManager::PrepareRuntime(SPendingConfig&& config, std::vector<EntityId>&& ids)
{
	if (!m_config.runtime_territories_enabled.m_value || m_runtimeRoots.empty())
	{
		Install(std::move(config), std::move(ids), {});
		return;
	}
	std::unordered_set<uint64_t> listed;
	for (EntityId id : ids)
	{
		if (id.IsValid())
		{
			listed.insert(id.GetValue());
		}
	}
	eastl::vector<IUniverseHierarchyService::SResolveEntityGEIDsRequest> requests;
	for (Entity root : m_runtimeRoots)
	{
		if (!root.IsValid() || root->IsRemoving() || !root->HasModifier(RuntimeTerritory) ||
			!listed.insert(root->GetEntityId().GetValue()).second)
		{
			continue;
		}
		IUniverseHierarchyService::SResolveEntityGEIDsRequest request{};
		request.entityId = root->GetEntityId();
		request.relativeToEntityId = NET_ROOT_ENTITYID;
		request.bIncludeMetadata = true;
		requests.push_back(request);
	}
	IUniverseHierarchyService* hierarchy = gEnv->pCIGServices->GetInternal()->GetUniverseHierarchyService();
	if (requests.empty() || !hierarchy)
	{
		Install(std::move(config), std::move(ids), {});
		return;
	}
	using Response = CigResult<eastl::vector<IUniverseHierarchyService::SResolveEntityGEIDsResponse>, CigError>;
	CFuture<Response> future = hierarchy->ResolveEntityGEIDs(gEnv->GetShardId(), requests, true, 120);
	m_runtimeFuture = future.OnResolved([generation = m_generation, callbacks = m_callbacks,
		pending = std::make_shared<SPendingConfig>(std::move(config)), ids = std::move(ids)](Response&& response) mutable
	{
		RuntimeMetadata metadata;
		if (response)
		{
			for (const IUniverseHierarchyService::SResolveEntityGEIDsResponse& entry : response.GetSuccess())
			{
				if (entry.superGUID.empty())
				{
					continue;
				}
				const CSuperGUID guid(NET_ROOT_ENTITYID, entry.superGUID);
				if (!guid.IsValid() || guid.GetRelativeToEntityId() != NET_ROOT_ENTITYID)
				{
					continue;
				}
				CryStringT<char> key;
				guid.Destruct(key);
				const char* name = entry.metadata.has_value() ? entry.metadata.value().name.c_str() : "";
				metadata.emplace(entry.entityId.GetValue(), std::make_pair(std::string(key.c_str()), std::string(name)));
			}
		}
		callbacks->Push([generation, pending, ids = std::move(ids), metadata = std::move(metadata)](CTerritoryManager& manager) mutable
		{
			if (generation == manager.m_generation)
			{
				manager.Install(std::move(*pending), std::move(ids), metadata);
			}
		});
	});
}

void CTerritoryManager::ClearTerritories()
{
	m_ready = false;
	for (STerritory& territory : m_active.territories)
	{
		m_model.GetDGSManager()->ReleaseClaim(*territory.claim);
	}
	for (const std::vector<Entity>* list : {&m_roots, &m_cachedRoots})
	{
		for (Entity root : *list)
		{
			if (root.IsValid())
			{
				CigPODWeakPtr<CReplicatedEntity>::const_pointer_cast(root)->SetTerritoryIndex(0xFFFF);
			}
		}
	}
	m_cachedRoots.clear();
	m_roots.clear();
	m_groupsById.clear();
	m_groupIds.clear();
	m_active = {};
}

void CTerritoryManager::Install(SPendingConfig&& config, std::vector<EntityId>&& ids, const RuntimeMetadata& metadata)
{
	ClearTerritories();
	m_active = std::move(config);
	for (STerritory& territory : m_active.territories)
	{
		m_model.GetDGSManager()->RegisterClaim(*territory.claim);
	}
	m_groupIds = std::move(ids);
	m_roots.resize(m_groupIds.size());
	for (size_t i = 0; i < m_groupIds.size(); ++i)
	{
		const EntityId id = m_groupIds[i];
		if (!id.IsValid() || !m_groupsById.emplace(id.GetValue(), i).second)
		{
			continue;
		}
		Entity root = m_model.ExternalGetReplicatedEntity(id);
		if (root.IsValid() && root->IsReplicationRoot())
		{
			BindRoot(root, i);
		}
	}
	if (m_config.runtime_territories_enabled.m_value)
	{
		m_runtimeRoots.erase(std::remove_if(m_runtimeRoots.begin(), m_runtimeRoots.end(), [](Entity root)
		{
			return !root.IsValid() || root->IsRemoving() || !root->HasModifier(RuntimeTerritory);
		}), m_runtimeRoots.end());
		std::stable_sort(m_runtimeRoots.begin(), m_runtimeRoots.end(), [&metadata](Entity left, Entity right)
		{
			const RuntimeMetadata::const_iterator a = metadata.find(left->GetEntityId().GetValue());
			const RuntimeMetadata::const_iterator b = metadata.find(right->GetEntityId().GetValue());
			if (a == metadata.end() || b == metadata.end())
			{
				return a != metadata.end();
			}
			return a->second.first < b->second.first;
		});
		for (Entity root : m_runtimeRoots)
		{
			if (root->GetTerritoryIndex() == 0xFFFF)
			{
				const RuntimeMetadata::const_iterator found = metadata.find(root->GetEntityId().GetValue());
				AppendRuntime(root, found == metadata.end() ? nullptr : &found->second);
			}
		}
	}
	m_ready = true;
}

void CTerritoryManager::BindRoot(Entity root, size_t index)
{
	const cig::territory::SStreamingGroupData& group = m_active.groups[index];
	m_roots[index] = root;
	CigPODWeakPtr<CReplicatedEntity>::const_pointer_cast(root)->SetTerritoryIndex(group.territoryIndex);
	if (group.grid)
	{
		const uint32_t expected = group.grid->Box() ? 0x479C0D1Du : 0x985C9D56u;
		STerritory& territory = m_active.territories[group.territoryIndex];
		territory.gridHost = root->IsZoneHost() && root->GetEntityClassCRC() == expected ? index : SIZE_MAX;
		if (territory.gridHost == SIZE_MAX)
		{
			CryLogAlways("[Territories] Invalid grid host for streaming group '%s'", group.name.c_str());
		}
	}
}

uint16_t CTerritoryManager::OnReplicationRootAdded(Entity root)
{
	if (!root.IsValid() || !root->IsReplicationRoot() || root->GetTerritoryIndex() != 0xFFFF)
	{
		return 0xFFFF;
	}
	const bool runtime = m_config.runtime_territories_enabled.m_value && root->HasModifier(RuntimeTerritory);
	if (runtime)
	{
		m_runtimeRoots.push_back(root);
	}
	const std::unordered_map<uint64_t, size_t>::const_iterator listed = m_groupsById.find(root->GetEntityId().GetValue());
	if (listed != m_groupsById.end())
	{
		BindRoot(root, listed->second);
		return root->GetTerritoryIndex();
	}
	return runtime && m_ready ? AppendRuntime(root, nullptr) : 0xFFFF;
}

uint16_t CTerritoryManager::AppendRuntime(Entity root, const std::pair<std::string, std::string>* metadata)
{
	if (m_active.territories.size() >= 0xFFFE)
	{
		CryLogAlways("[Territories] Cannot create runtime territory for '%s' (limit is 65534)", root->GetName());
		return 0xFFFF;
	}
	const uint16_t index = static_cast<uint16_t>(m_active.territories.size());
	const size_t groupIndex = m_active.groups.size();
	STerritory& territory = m_active.territories.emplace_back();
	char name[64];
	std::snprintf(name, sizeof(name), "Runtime Territory %03u", static_cast<unsigned int>(index));
	territory.name = metadata && !metadata->second.empty() ? metadata->second : name;
	territory.groups.push_back(groupIndex);
	territory.releaseViewOnUnused = m_config.runtime_release_view_on_unused.m_value != 0;
	territory.explicitRelease = true;
	territory.explicitLabel = true;
	territory.explicitBias = true;
	territory.explicitProtection = true;
	territory.explicitFresh = true;
	SDGSClaimParams params = m_config.ClaimDefaults(true);
	if (metadata)
	{
		territory.entityCount = CountTerritoryEntities(root);
		params.DeriveClaimBiasFromEntityCount(territory.entityCount, m_config.generation_claim_bias_entities_per_unit.m_value,
			m_config.generation_claim_bias_max.m_value);
	}
	territory.claim = std::make_unique<CDGSClaim>(std::move(params), true);
	cig::territory::SStreamingGroupData& group = m_active.groups.emplace_back();
	group.territoryIndex = index;
	group.name = root->GetName();
	if (metadata)
	{
		group.superGUID = metadata->first;
	}
	m_groupIds.push_back(root->GetEntityId());
	m_groupsById.emplace(root->GetEntityId().GetValue(), groupIndex);
	m_roots.emplace_back();
	BindRoot(root, groupIndex);
	m_model.GetDGSManager()->RegisterClaim(*territory.claim);
	return index;
}

uint16_t CTerritoryManager::FindTerritoryOfEntity(Entity entity) const
{
	if (!m_ready || !entity.IsValid())
	{
		return 0xFFFE;
	}
	bool authority = false;
	for (Entity root = entity->GetReplicationRoot(); root.IsValid(); )
	{
		Entity parent = root->GetParent();
		if (!parent.IsValid())
		{
			break;
		}
		authority = authority || root->IsAuthorityRoot();
		uint16_t index = parent->GetTerritoryIndex();
		if (authority && index != 0xFFFF)
		{
			if (index >= m_active.territories.size())
			{
				return 0xFFFE;
			}
			const size_t gridHost = m_active.territories[index].gridHost;
			if (gridHost != SIZE_MAX && m_roots[gridHost].Get() == parent.Get())
			{
				index = m_active.groups[gridHost].grid->Resolve(root->GetTransform().Get().t, index);
			}
			if (root->CheckFlagsAny(0x22000) && root->GetTerritoryIndex() == 0xFFFF)
			{
				std::lock_guard<std::mutex> lock(m_cacheMutex);
				if (root->GetTerritoryIndex() == 0xFFFF)
				{
					m_cachedRoots.push_back(root);
					CigPODWeakPtr<CReplicatedEntity>::const_pointer_cast(root)->SetTerritoryIndex(index);
				}
			}
			return index;
		}
		root = parent->GetReplicationRoot();
	}
	return 0xFFFE;
}

void CTerritoryManager::ResetUsage()
{
	for (STerritory& territory : m_active.territories)
	{
		territory.claim->ResetUsage();
	}
}

void CTerritoryManager::ResetUnusedGoverningViews()
{
	for (STerritory& territory : m_active.territories)
	{
		if (territory.releaseViewOnUnused && !territory.claim->IsUsed())
		{
			m_model.GetDGSManager()->ReleaseClaim(*territory.claim);
		}
	}
}

std::weak_ptr<IReplicationView> CTerritoryManager::RequestGoverningView(uint16_t index, const CCigBitSet<1024>* replicas)
{
	CDGSClaim& claim = *m_active.territories[index].claim;
	claim.MarkUsed();
	CDGSManager& manager = *m_model.GetDGSManager();
	if (!claim.IsRequested())
	{
		manager.RequestClaim(claim);
	}
	if (replicas && claim.GetParams().requireFreshDgs && claim.GetDGSIndex() == UINT16_MAX)
	{
		manager.RecordReplicas(claim, *replicas);
	}
	return manager.GetClaimView(claim);
}

std::weak_ptr<IReplicationView> CTerritoryManager::GetGoverningViewOfTerritory(uint16_t index) const
{
	if (index >= m_active.territories.size())
	{
		return {};
	}
	return m_model.GetDGSManager()->GetClaimView(*m_active.territories[index].claim);
}

void CTerritoryManager::NetDumpTerritory(uint16_t index) const
{
	const STerritory& territory = m_active.territories[index];
	CryLogAlways("[Territories] Territory '%s' (index:%u, groups:%zu, reserved bias:%.4f, DGS:%u)", territory.name.c_str(),
		static_cast<unsigned int>(index), territory.groups.size(), territory.claim->GetParams().reservedBias,
		static_cast<unsigned int>(territory.claim->GetDGSIndex()));
	for (size_t group : territory.groups)
	{
		CryLogAlways("[Territories] Streaming group '%s' (SuperGUID:'%s')", m_active.groups[group].name.c_str(), m_active.groups[group].superGUID.c_str());
	}
}

void CTerritoryManager::NetDumpTerritories() const
{
	for (uint16_t i = 0; i < m_active.territories.size(); ++i)
	{
		NetDumpTerritory(i);
	}
}

void CTerritoryManager::NetDumpCurrentTerritory(Entity entity) const
{
	const uint16_t index = FindTerritoryOfEntity(entity);
	if (index < m_active.territories.size())
	{
		NetDumpTerritory(index);
	}
	else
	{
		CryLogAlways("[Territories] No territory found for the current entity");
	}
}

void CTerritoryManager::NetDumpCurrentTerritoriesConfigurationToFile()
{
	CTimeValue time;
	gEnv->pSystem->GetITimer()->GetPosixLocal(time);
	CryStackStringT<char, 512> filename;
	filename.Format("territories_%u_%zu_%s.json", static_cast<unsigned int>(m_mode), m_active.territories.size(), time.Stringify().c_str());
	std::vector<json_t*> groups;
	cig::territory::Document snapshot = cig::territory::WriteTerritoryConfig(m_active, TerritoryLevel(), groups);
	json_t* list = json_object_get(snapshot.get(), "Territories");
	std::vector<std::vector<json_t*>> references(groups.size());
	for (size_t i = 0; i < m_active.territories.size(); ++i)
	{
		const STerritory& territory = m_active.territories[i];
		json_t* item = json_array_get(list, i);
		if (territory.boxHost != SIZE_MAX)
		{
			references[territory.boxHost].push_back(json_object_get(item, "BoxCells"));
		}
		if (territory.octHost != SIZE_MAX)
		{
			references[territory.octHost].push_back(json_object_get(item, "OctTiles"));
		}
	}
	eastl::vector<IUniverseHierarchyService::SResolveEntityGEIDsRequest> requests;
	std::unordered_map<uint64_t, size_t> byId;
	for (size_t i = 0; i < groups.size(); ++i)
	{
		if (!m_groupIds[i].IsValid() || !byId.emplace(m_groupIds[i].GetValue(), i).second)
		{
			continue;
		}
		IUniverseHierarchyService::SResolveEntityGEIDsRequest request{};
		request.entityId = m_groupIds[i];
		request.relativeToEntityId = NET_ROOT_ENTITYID;
		request.bIncludeMetadata = true;
		requests.push_back(request);
		if (m_roots[i].IsValid())
		{
			json_object_set_new(groups[i], "ClassName", json_string(m_roots[i]->GetEntityClassName()));
		}
	}
	IUniverseHierarchyService* hierarchy = gEnv->pCIGServices->GetInternal()->GetUniverseHierarchyService();
	if (!hierarchy && !requests.empty())
	{
		CryLogAlways("[Territories] Cannot resolve streaming groups for file: %s", filename.c_str());
		return;
	}
	m_exportFuture.Cancel();
	if (requests.empty())
	{
		if (json_dump_file(snapshot.get(), filename.c_str(), JSON_INDENT(2)) != 0)
		{
			CryLogAlways("[Territories] Failed to export configuration: %s", filename.c_str());
		}
		return;
	}
	using Response = CigResult<eastl::vector<IUniverseHierarchyService::SResolveEntityGEIDsResponse>, CigError>;
	CFuture<Response> future = hierarchy->ResolveEntityGEIDs(gEnv->GetShardId(), requests, true, 120);
	m_exportFuture = future.OnResolved([document = std::shared_ptr<json_t>(std::move(snapshot)), groups = std::move(groups),
		byId = std::move(byId), references = std::move(references), file = CryStringT<char>(filename.c_str())](Response&& response)
	{
		if (!response)
		{
			CryLogAlways("[Territories] Failed to resolve streaming groups for file: %s", file.c_str());
			return;
		}
		for (const IUniverseHierarchyService::SResolveEntityGEIDsResponse& entry : response.GetSuccess())
		{
			const std::unordered_map<uint64_t, size_t>::const_iterator found = byId.find(entry.entityId.GetValue());
			if (found == byId.end() || entry.superGUID.empty())
			{
				continue;
			}
			const CSuperGUID guid(NET_ROOT_ENTITYID, entry.superGUID);
			if (!guid.IsValid() || guid.GetRelativeToEntityId() != NET_ROOT_ENTITYID)
			{
				continue;
			}
			CryStringT<char> text;
			guid.Destruct(text);
			json_t* group = groups[found->second];
			json_object_set_new(group, "SuperGUID", json_string(text.c_str()));
			for (json_t* reference : references[found->second])
			{
				json_object_set_new(reference, "SuperGUID", json_string(text.c_str()));
			}
			if (entry.metadata.has_value())
			{
				const IUniverseHierarchyService::SEntityMetadata& metadata = entry.metadata.value();
				static const char* const types[] = {"Invalid", "Universe", "SolarSystem", "ObjectContainer", "Location", "Editor"};
				const uint32_t type = static_cast<uint32_t>(metadata.type);
				json_t* fields = json_object();
				json_object_set_new(group, "Metadata", fields);
				json_object_set_new(fields, "LocationID", json_integer(metadata.locationId));
				json_object_set_new(fields, "LocationName", json_string(metadata.locationName.c_str()));
				json_object_set_new(fields, "OCName", json_string(metadata.ocName.c_str()));
				json_object_set_new(fields, "TypeName", json_string(types[type < 6 ? type : 0]));
				json_object_set_new(fields, "Entities", json_integer(metadata.numEntities));
				json_object_set_new(fields, "EntitiesMoveable", json_integer(metadata.numEntitiesMoveable));
				json_object_set_new(fields, "EntitiesImmovable", json_integer(metadata.numEntitiesImmovable));
			}
		}
		json_t* territories = json_object_get(document.get(), "Territories");
		for (size_t i = 0; i < json_array_size(territories); ++i)
		{
			json_t* item = json_array_get(territories, i);
			json_t* roots = json_object_get(item, "StreamingGroups");
			for (size_t j = json_array_size(roots); j > 0; --j)
			{
				if (json_string_length(json_object_get(json_array_get(roots, j - 1), "SuperGUID")) == 0)
				{
					json_array_remove(roots, j - 1);
				}
			}
			for (const char* key : {"BoxCells", "OctTiles"})
			{
				if (!json_string_length(json_object_get(json_object_get(item, key), "SuperGUID")))
				{
					json_object_del(item, key);
				}
			}
		}
		if (json_dump_file(document.get(), file.c_str(), JSON_INDENT(2)) != 0)
		{
			CryLogAlways("[Territories] Failed to export configuration: %s", file.c_str());
		}
	});
}
