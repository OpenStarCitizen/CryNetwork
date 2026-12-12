#pragma once

#include <CryCore/StartupConfig/StartupConfig.h>
#include "Replication/Structs/SDGSClaimParams.h"

struct STerritoryManagerConfig : public StartupConfig::IConfig
{
	StartupConfig::SValue<const char*> default_config_file;
	StartupConfig::SValue<bool> seed_configuration;
	StartupConfig::SValue<bool> use_config_service_territories;
	StartupConfig::SValue<bool> use_config_file_territories;
	StartupConfig::SValue<int> fallback_mode;
	StartupConfig::SValue<bool> runtime_release_view_on_unused;
	StartupConfig::SValue<bool> default_release_view_on_unused;
	StartupConfig::SValue<float> default_claim_reservation_bias;
	StartupConfig::SValue<const char*> default_claim_label;
	StartupConfig::SValue<int> default_claim_overload_protection;
	StartupConfig::SValue<bool> default_claim_require_fresh_dgs;
	StartupConfig::SValue<bool> runtime_territories_enabled;
	StartupConfig::SValue<float> runtime_claim_reservation_bias;
	StartupConfig::SValue<const char*> runtime_claim_label;
	StartupConfig::SValue<int> runtime_claim_overload_protection;
	StartupConfig::SValue<bool> runtime_claim_require_fresh_dgs;
	StartupConfig::SValue<bool> auto_grid_enabled;
	StartupConfig::SValue<float> generation_claim_bias_entities_per_unit;
	StartupConfig::SValue<float> generation_claim_bias_max;
	StartupConfig::SValue<float> auto_bias_target;
	StartupConfig::SValue<float> auto_max_join_distance;
	StartupConfig::SValue<int> auto_grid_max_box_subdivisions;
	StartupConfig::SValue<int> auto_grid_max_oct_subdivisions;

	SDGSClaimParams ClaimDefaults(bool runtime) const;

private:
	explicit STerritoryManagerConfig(StartupConfig::IConfigManager* pManager);
	friend struct StartupConfig::SAutoRegisterConfig<STerritoryManagerConfig>;
	friend class ICigStartupConfig;
};
