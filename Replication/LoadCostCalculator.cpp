#include "StdAfx.h"
#include "LoadCostCalculator.h"

#include <cmath>
#include <map>
#include <string>

#include <CryCore/Memory/IMemoryManager.h>
#include <CryEntitySystem/IEntitySystem.h>
#include <CryServices/IMetrics.h>
#include <CrySystem/ICigServices.h>

#include "Network.h"
#include "Replication/ReplicationModel.h"

SLoadCostCalculatorConfig::SLoadCostCalculatorConfig(StartupConfig::IConfigManager* pManager)
	: StartupConfig::IConfig(pManager, "net_rl", "load_cost_calculator", "Configuration for the server load balancing cost calculator")
	, send_load_cost_interval(this, "send_load_cost_interval", 2.0f)
	, send_cost_tolerance(this, "send_cost_tolerance", 2.0f)
	, main_thread_stall_threshold_seconds(this, "main_thread_stall_threshold_seconds", 30.0f)
	, main_thread_stall_cost_rate(this, "main_thread_stall_cost_rate", 1.5f)
	, frame_time_weight(this, "frame_time_weight", 2.0f)
	, working_memory_usage_weight(this, "working_memory_usage_weight", 2.0f)
	, committed_memory_usage_weight(this, "committed_memory_usage_weight", 1.0f)
	, entity_count_weight(this, "entity_count_weight", 0.0001f)
	, bandwidth_recv_weight(this, "bandwidth_recv_weight", 0.001f)
	, frame_time_bias(this, "frame_time_bias", 33.0f)
	, working_memory_usage_bias(this, "working_memory_usage_bias", 30)
	, committed_memory_usage_bias(this, "committed_memory_usage_bias", 40)
	, entity_count_bias(this, "entity_count_bias", 100000)
	, bandwidth_recv_bias(this, "bandwidth_recv_bias", 1000.0f)
{
}

StartupConfig::SAutoRegisterConfig<SLoadCostCalculatorConfig> g_AutoRegConfigSLoadCostCalculatorConfig;

CLoadCostCalculator::CLoadCostCalculator(CReplicationModel* pModel)
	: m_loadBalancingCost(0.0)
	, m_frameCount(0u)
	, m_sumDifferenceAverageFrameTime(0.0f)
	, m_averageFrameTime(0.0f)
	, m_totalBitsPerSecondRecv(0.0f)
	, m_lock()
	, m_lastUpdate(gEnv->pTimer->GetAsyncTime())
	, m_config(&gEnv->pStartupConfig->GetConfig<SLoadCostCalculatorConfig>())
	, m_pModel(pModel)
	, m_pLoadBalancingCost()
	, m_pFrameTimeCost()
	, m_pMemoryStatsCost()
	, m_pEntityCountCost()
	, m_pBandwidthRecvCost()
{
	InitMetrics();

	if (m_config->send_load_cost_interval.m_value > 0.0f && m_pModel != nullptr)
	{
		CTimeValue delay;
		delay.SetSeconds(m_config->send_load_cost_interval.m_value);
		m_pModel->QueueTimer(delay, [this](CTimeValue scheduledTime)
		{
			CalculateAndSendLoadBalancingCostTimerCallback(scheduledTime);
		});
	}
}

CLoadCostCalculator::~CLoadCostCalculator()
{
	if (gEnv->pCIGServices->GetMetrics() != nullptr)
	{
		if (m_pLoadBalancingCost != nullptr)
		{
			m_pLoadBalancingCost->Set(0.0);
		}
		if (m_pFrameTimeCost != nullptr)
		{
			m_pFrameTimeCost->Set(0.0);
		}
		if (m_pMemoryStatsCost != nullptr)
		{
			m_pMemoryStatsCost->Set(0.0);
		}
		if (m_pEntityCountCost != nullptr)
		{
			m_pEntityCountCost->Set(0.0);
		}
		if (m_pBandwidthRecvCost != nullptr)
		{
			m_pBandwidthRecvCost->Set(0.0);
		}
	}
}

void CLoadCostCalculator::MainThreadTick()
{
	static const cig::static_function_name fn(__FUNCSIG__);
	CryAutoLock<CIGCriticalSection> lock(m_lock, fn, true);

	const CTimeValue now = gEnv->pTimer->GetAsyncTime();
	const float frameTimeMs = gEnv->pTimer->GetFrameTime() * 1000.0f;
	m_sumDifferenceAverageFrameTime += (frameTimeMs - m_averageFrameTime);
	++m_frameCount;
	m_lastUpdate = now;

	const SNetworkProfilingStats stats = CNetwork::Get()->ReadProfilingStatistics();
	m_totalBitsPerSecondRecv = static_cast<float>(stats.m_bandwidthRecv.m_bitsPerSecond);
}

void CLoadCostCalculator::CalculateAndSendLoadBalancingCost()
{
	CIG_PROFILE_SCOPE("CLoadCostCalculator::CalculateAndSendLoadBalancingCost");

	static const cig::static_function_name fn(__FUNCSIG__);
	CryAutoLock<CIGCriticalSection> lock(m_lock, fn, true);

	if (m_frameCount != 0u)
	{
		m_averageFrameTime += m_sumDifferenceAverageFrameTime / static_cast<float>(m_frameCount);
		m_frameCount = 0u;
		m_sumDifferenceAverageFrameTime = 0.0f;
	}

	const CTimeValue now = gEnv->pTimer->GetAsyncTime();
	const double secondsSinceLastUpdate = (now - m_lastUpdate).GetSecondsAsDouble();
	double stallCost = 0.0;
	if (static_cast<float>(secondsSinceLastUpdate) > m_config->main_thread_stall_threshold_seconds.m_value)
	{
		stallCost = static_cast<double>(
			(static_cast<float>(secondsSinceLastUpdate) - m_config->main_thread_stall_threshold_seconds.m_value)
			* m_config->main_thread_stall_cost_rate.m_value);
	}

	const double frameTimeCost = stallCost
		+ (static_cast<double>(m_averageFrameTime) - static_cast<double>(m_config->frame_time_bias.m_value))
		* static_cast<double>(m_config->frame_time_weight.m_value);

	double memoryStatsCost = 0.0;
	if (gEnv->pSystem != nullptr)
	{
		if (IMemoryManager* pMemoryManager = gEnv->pSystem->GetIMemoryManager())
		{
			SSystemMemoryStatistics memStats{};
			pMemoryManager->GetSystemMemoryStatistics(&memStats);

			const uint64_t workingMemoryGB = memStats.WorkingSetSize / 1000000000ULL;
			memoryStatsCost += (static_cast<double>(workingMemoryGB) - static_cast<double>(m_config->working_memory_usage_bias.m_value))
				* static_cast<double>(m_config->working_memory_usage_weight.m_value);

			const uint64_t committedMemoryGB = memStats.CommitSize / 1000000000ULL;
			if (committedMemoryGB >= static_cast<uint64_t>(m_config->committed_memory_usage_bias.m_value))
			{
				memoryStatsCost += (static_cast<double>(committedMemoryGB) - static_cast<double>(m_config->committed_memory_usage_bias.m_value))
					* static_cast<double>(m_config->committed_memory_usage_weight.m_value);
			}
		}
	}

	double entityCountCost = 0.0;
	if (IEntitySystem* pEntitySystem = gEnv->pEntitySystem)
	{
		const int entityCount = pEntitySystem->GetEntityCount();
		entityCountCost = (static_cast<double>(static_cast<uint32_t>(entityCount)) - static_cast<double>(m_config->entity_count_bias.m_value))
			* static_cast<double>(m_config->entity_count_weight.m_value);
	}

	const double bandwidthRecvCost = ((static_cast<double>(m_totalBitsPerSecondRecv) / 1000.0) - static_cast<double>(m_config->bandwidth_recv_bias.m_value))
		* static_cast<double>(m_config->bandwidth_recv_weight.m_value);

	const double totalCost = frameTimeCost + memoryStatsCost + entityCountCost + bandwidthRecvCost;
	if (std::abs(totalCost - static_cast<double>(m_loadBalancingCost)) >= static_cast<double>(m_config->send_cost_tolerance.m_value))
	{
		m_pModel->SendLoadBalancingCost(static_cast<float>(totalCost));
		m_loadBalancingCost = totalCost;
	}

	if (gEnv->pCIGServices->GetMetrics() != nullptr)
	{
		if (m_pLoadBalancingCost != nullptr)
		{
			m_pLoadBalancingCost->Set(totalCost);
		}
		if (m_pFrameTimeCost != nullptr)
		{
			m_pFrameTimeCost->Set(frameTimeCost);
		}
		if (m_pMemoryStatsCost != nullptr)
		{
			m_pMemoryStatsCost->Set(memoryStatsCost);
		}
		if (m_pEntityCountCost != nullptr)
		{
			m_pEntityCountCost->Set(entityCountCost);
		}
		if (m_pBandwidthRecvCost != nullptr)
		{
			m_pBandwidthRecvCost->Set(bandwidthRecvCost);
		}
	}
}

void CLoadCostCalculator::CalculateAndSendLoadBalancingCostTimerCallback(CTimeValue)
{
	if (m_config->send_load_cost_interval.m_value > 0.0f)
	{
		CalculateAndSendLoadBalancingCost();

		CTimeValue delay;
		delay.SetSeconds(m_config->send_load_cost_interval.m_value);
		m_pModel->QueueTimer(delay, [this](CTimeValue scheduledTime)
		{
			CalculateAndSendLoadBalancingCostTimerCallback(scheduledTime);
		});
	}
}

void CLoadCostCalculator::InitMetrics()
{
	IMetrics* pMetrics = gEnv->pCIGServices->GetMetrics();
	if (pMetrics == nullptr)
	{
		return;
	}

	const std::string appName(gEnv->szApplicationName);

	std::map<std::string, std::string> loadBalancingTags{
		{ "mesh_node", appName },
		{ "type", "load_balancing_cost" }
	};
	m_pLoadBalancingCost = pMetrics->CreateGauge(Metrics::Domain::load_balancing, Metrics::Metric::cost, loadBalancingTags, "Server load balancing cost");

	std::map<std::string, std::string> frameTimeTags{
		{ "mesh_node", appName },
		{ "type", "frame_time_cost" }
	};
	m_pFrameTimeCost = pMetrics->CreateGauge(Metrics::Domain::load_balancing, Metrics::Metric::cost, frameTimeTags, "Frame time load cost");

	std::map<std::string, std::string> memoryStatsTags{
		{ "mesh_node", appName },
		{ "type", "memory_stats_cost" }
	};
	m_pMemoryStatsCost = pMetrics->CreateGauge(Metrics::Domain::load_balancing, Metrics::Metric::cost, memoryStatsTags, "Memory stats load cost");

	std::map<std::string, std::string> entityCountTags{
		{ "mesh_node", appName },
		{ "type", "entity_count_cost" }
	};
	m_pEntityCountCost = pMetrics->CreateGauge(Metrics::Domain::load_balancing, Metrics::Metric::cost, entityCountTags, "Entity count load cost");

	std::map<std::string, std::string> bandwidthRecvTags{
		{ "mesh_node", appName },
		{ "type", "bandwidth_recv_cost" }
	};
	m_pBandwidthRecvCost = pMetrics->CreateGauge(Metrics::Domain::load_balancing, Metrics::Metric::cost, bandwidthRecvTags, "Ingress load cost");
}
