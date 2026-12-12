#pragma once

#include <StartupConfig/CigStartupConfig.h>
#include "Replication/Structs/SDGSFleetSettings.h"

struct SDGSManagerConfig : public StartupConfig::IConfig
{
	StartupConfig::SValue<int> dgs_retrieval_retries;
	StartupConfig::SValue<int> fleet_min;
	StartupConfig::SValue<int> fleet_max;
	StartupConfig::SValue<int> unused_min;
	StartupConfig::SValue<int> unused_max;
	StartupConfig::SValue<float> unused_timeout;
	StartupConfig::SValue<float> restart_days;
	StartupConfig::SValue<float> underloaded_enter;
	StartupConfig::SValue<float> underloaded_leave;
	StartupConfig::SValue<float> full_leave;
	StartupConfig::SValue<float> full_enter;
	StartupConfig::SValue<float> overloaded_leave;
	StartupConfig::SValue<float> overloaded_enter;
	StartupConfig::SValue<float> balance_tolerance;
	StartupConfig::SValue<float> growth_delay;
	StartupConfig::SValue<int> growth_by_overflow;
	StartupConfig::SValue<int> unused_prefer_oldest;
	StartupConfig::SValue<int> claim_overload_protection_ceiling;
	StartupConfig::SValue<int> claim_overload_protection_override;
	StartupConfig::SValue<int> allow_claim_exclusivity;
	StartupConfig::SValue<int> fresh_dgs_mode;

	SDGSFleetSettings Read() const;

private:
	friend struct StartupConfig::SAutoRegisterConfig<SDGSManagerConfig>;
	friend class ICigStartupConfig;
	explicit SDGSManagerConfig(StartupConfig::IConfigManager* pManager);
};
