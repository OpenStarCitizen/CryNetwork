#pragma once

#include <limits>
#include <CrySystem/StartupConfig/IConfig.h>

struct SReplicationViewNetworkedConfig : public StartupConfig::IConfig
{
private:
	friend struct StartupConfig::SAutoRegisterConfig<SReplicationViewNetworkedConfig>;
	friend class ICigStartupConfig;

	explicit SReplicationViewNetworkedConfig(StartupConfig::IConfigManager* pManager)
		: StartupConfig::IConfig(pManager, "net_rl", "netview", "ReplicationViewNetworked settings")
		, dirty_list_max_server(this, "dirty_list_max_server", 3200000)
		, dirty_list_keep_server(this, "dirty_list_keep_server", 320000)
		, dirty_list_max_client(this, "dirty_list_max_client", 1600000)
		, dirty_list_keep_client(this, "dirty_list_keep_client", 160000)
		, snaphot_writes_max_to_server(this, "snaphot_writes_max_to_server", std::numeric_limits<int>::max())
		, snaphot_writes_max_to_client(this, "snaphot_writes_max_to_client", std::numeric_limits<int>::max())
		, snaphot_writes_max_server_to_replicant(this, "snaphot_writes_max_server_to_replicant", std::numeric_limits<int>::max())
		, snaphot_writes_max_client_to_replicant(this, "snaphot_writes_max_client_to_replicant", std::numeric_limits<int>::max())
		, extrapolated_score_weight(this, "extrapolated_score_weight", 0.4f)
		, extrapolated_score_min_binds(this, "extrapolated_score_min_binds", 1000)
		, tick_interval(this, "tick_interval", 0.2f)
	{
	}

public:
	StartupConfig::SValue<int> dirty_list_max_server;
	StartupConfig::SValue<int> dirty_list_keep_server;
	StartupConfig::SValue<int> dirty_list_max_client;
	StartupConfig::SValue<int> dirty_list_keep_client;
	StartupConfig::SValue<int> snaphot_writes_max_to_server;
	StartupConfig::SValue<int> snaphot_writes_max_to_client;
	StartupConfig::SValue<int> snaphot_writes_max_server_to_replicant;
	StartupConfig::SValue<int> snaphot_writes_max_client_to_replicant;
	StartupConfig::SValue<float> extrapolated_score_weight;
	StartupConfig::SValue<int> extrapolated_score_min_binds;
	StartupConfig::SValue<float> tick_interval;
};
