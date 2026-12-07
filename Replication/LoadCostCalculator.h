#pragma once

#include <cstdint>
#include <memory>

#include <CrySystem/StartupConfig/IConfig.h>
#include <CrySystem/TimeValue.h>
#include <CryThreading/CigCriticalSection.h>

class CReplicationModel;

namespace Metrics
{
	struct IGauge;
	template <typename TMetric>
	class IVariableMetric;
}

struct SLoadCostCalculatorConfig : public StartupConfig::IConfig
{
private:
	friend struct StartupConfig::SAutoRegisterConfig<SLoadCostCalculatorConfig>;
	friend class ICigStartupConfig;

	explicit SLoadCostCalculatorConfig(StartupConfig::IConfigManager* pManager);

public:
	StartupConfig::SValue<float> send_load_cost_interval;
	StartupConfig::SValue<float> send_cost_tolerance;
	StartupConfig::SValue<float> main_thread_stall_threshold_seconds;
	StartupConfig::SValue<float> main_thread_stall_cost_rate;
	StartupConfig::SValue<float> frame_time_weight;
	StartupConfig::SValue<float> working_memory_usage_weight;
	StartupConfig::SValue<float> committed_memory_usage_weight;
	StartupConfig::SValue<float> entity_count_weight;
	StartupConfig::SValue<float> bandwidth_recv_weight;
	StartupConfig::SValue<float> frame_time_bias;
	StartupConfig::SValue<int> working_memory_usage_bias;
	StartupConfig::SValue<int> committed_memory_usage_bias;
	StartupConfig::SValue<int> entity_count_bias;
	StartupConfig::SValue<float> bandwidth_recv_bias;
};

class CLoadCostCalculator
{
public:
	explicit CLoadCostCalculator(CReplicationModel* pModel);
	~CLoadCostCalculator();

	void MainThreadTick();

private:
	void CalculateAndSendLoadBalancingCost();
	void CalculateAndSendLoadBalancingCostTimerCallback(CTimeValue scheduledTime);
	void InitMetrics();

	long double m_loadBalancingCost;
	unsigned int m_frameCount;
	float m_sumDifferenceAverageFrameTime;
	float m_averageFrameTime;
	float m_totalBitsPerSecondRecv;
	CIGCriticalSection m_lock;
	CTimeValue m_lastUpdate;
	const SLoadCostCalculatorConfig* m_config;
	CReplicationModel* m_pModel;
	std::shared_ptr<Metrics::IVariableMetric<Metrics::IGauge>> m_pLoadBalancingCost;
	std::shared_ptr<Metrics::IVariableMetric<Metrics::IGauge>> m_pFrameTimeCost;
	std::shared_ptr<Metrics::IVariableMetric<Metrics::IGauge>> m_pMemoryStatsCost;
	std::shared_ptr<Metrics::IVariableMetric<Metrics::IGauge>> m_pEntityCountCost;
	std::shared_ptr<Metrics::IVariableMetric<Metrics::IGauge>> m_pBandwidthRecvCost;
};
