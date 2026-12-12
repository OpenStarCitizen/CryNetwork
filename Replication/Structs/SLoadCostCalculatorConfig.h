#pragma once

#include <CrySystem/StartupConfig/IConfig.h>

struct SLoadCostCalculatorConfig : public StartupConfig::IConfig
{
private:
	friend struct StartupConfig::SAutoRegisterConfig<SLoadCostCalculatorConfig>;
	friend class ICigStartupConfig;

	explicit SLoadCostCalculatorConfig(StartupConfig::IConfigManager* pManager);

public:
	StartupConfig::SValue<float> send_load_cost_interval;
	StartupConfig::SValue<int> send_load_cost_num_retries;
	StartupConfig::SValue<float> send_cost_tolerance;
	StartupConfig::SValue<int> send_entity_tolerance;
	StartupConfig::SValue<float> share;
	StartupConfig::SValue<float> frame_target_min;
	StartupConfig::SValue<float> frame_sensitivity;
	StartupConfig::SValue<float> memory_penalty_threshold;
	StartupConfig::SValue<float> memory_penalty_growth;
	StartupConfig::SValue<float> memory_penalty_sensitivity;
	StartupConfig::SValue<float> cpu_sensitivity;
	StartupConfig::SValue<float> cpu_sample_min_interval;
	StartupConfig::SValue<float> bandwidth_recv_limit;
	StartupConfig::SValue<float> bandwidth_recv_sensitivity;
	StartupConfig::SValue<float> bandwidth_sent_limit;
	StartupConfig::SValue<float> bandwidth_send_sensitivity;
	StartupConfig::SValue<float> bandwidth_smoothing_blend;
	StartupConfig::SValue<int> streaming_min_binds;
	StartupConfig::SValue<float> streaming_sensitivity;
	StartupConfig::SValue<float> combined_sensitivity;
	StartupConfig::SValue<float> min_load;
};
