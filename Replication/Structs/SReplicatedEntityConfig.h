#pragma once

#include <CryCore/StartupConfig/StartupConfig.h>

struct SReplicatedEntityConfig : public StartupConfig::IConfig
{
	StartupConfig::SValue<bool> enable_zone_attached_authority_roots;

private:
	explicit SReplicatedEntityConfig(StartupConfig::IConfigManager* pManager)
		: StartupConfig::IConfig(pManager, "net_rl", "replicated_entity", "Replicated Entity settings")
		, enable_zone_attached_authority_roots(this, "enable_zone_attached_authority_roots", false)
	{
	}

	friend struct StartupConfig::SAutoRegisterConfig<SReplicatedEntityConfig>;
	friend class ICigStartupConfig;
};
