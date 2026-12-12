#include "StdAfx.h"
#include "LoadCostCalculator.h"

#include <algorithm>
#include <cstring>
#include <map>
#include <string>
#include <utility>
#include <CrySystem/Trace/CigTrace.h>
#include <CrySystem/ICigServices.h>
#include <CrySystem/IConsole.h>
#include <CrySystem/ITimer.h>
#include "Network.h"
#include "Replication/LoadCostPlatform.h"
#include "Replication/ReplicationViewNetworked.h"
#include "Replication/Structs/SLoadCostCalculatorConfig.h"
#include "Replication/Structs/SLoadCostMetrics.h"

SLoadCostCalculatorConfig::SLoadCostCalculatorConfig(StartupConfig::IConfigManager* pManager)
	: StartupConfig::IConfig(pManager, "net_rl", "load_cost_calculator", "Configuration for the server load balancing cost calculator")
	, send_load_cost_interval(this, "send_load_cost_interval", 2.0f)
	, send_load_cost_num_retries(this, "send_load_cost_num_retries", 10)
	, send_cost_tolerance(this, "send_cost_tolerance", 0.025f)
	, send_entity_tolerance(this, "send_entity_tolerance", 50)
	, share(this, "share", 1.0f)
	, frame_target_min(this, "frame_target_min", 0.05f)
	, frame_sensitivity(this, "frame_sensitivity", 1.0f)
	, memory_penalty_threshold(this, "memory_penalty_threshold", 0.9f)
	, memory_penalty_growth(this, "memory_penalty_growth", 40.0f)
	, memory_penalty_sensitivity(this, "memory_penalty_sensitivity", 0.6f)
	, cpu_sensitivity(this, "cpu_sensitivity", 1.0f)
	, cpu_sample_min_interval(this, "cpu_sample_min_interval", 0.1f)
	, bandwidth_recv_limit(this, "bandwidth_recv_limit", 8000000000.0f)
	, bandwidth_recv_sensitivity(this, "bandwidth_recv_sensitivity", 1.0f)
	, bandwidth_sent_limit(this, "bandwidth_sent_limit", 8000000000.0f)
	, bandwidth_send_sensitivity(this, "bandwidth_send_sensitivity", 1.0f)
	, bandwidth_smoothing_blend(this, "bandwidth_smoothing_blend", 0.2f)
	, streaming_min_binds(this, "streaming_min_binds", 1000)
	, streaming_sensitivity(this, "streaming_sensitivity", 0.4f)
	, combined_sensitivity(this, "combined_sensitivity", 0.01f)
	, min_load(this, "min_load", 0.0f)
{
}

StartupConfig::SAutoRegisterConfig<SLoadCostCalculatorConfig> g_AutoRegConfigSLoadCostCalculatorConfig;

namespace
{
	std::shared_ptr<Metrics::IVariableMetric<Metrics::IGauge>> CreateLoadGauge(
		IMetrics& metrics, const char* factor, const char* stage, const char* description,
		Metrics::Metric metric = Metrics::Metric::cost, Metrics::Unit unit = Metrics::Unit::none, const char* type = nullptr)
	{
		std::map<std::string, std::string> labels{ { "factor", factor }, { "stage", stage } };
		if (type)
		{
			labels.emplace("type", type);
		}
		const Metrics::Suffix suffix = std::strcmp(stage, "weighted") == 0 ? Metrics::Suffix::average : Metrics::Suffix::current;
		return metrics.CreateGauge(Metrics::Domain::load_balancing, metric, unit, suffix, std::move(labels), description);
	}
}

CLoadCostCalculator::CLoadCostCalculator(CReplicationViewNetworked& view)
	: m_config(gEnv->pStartupConfig->GetConfig<SLoadCostCalculatorConfig>())
	, m_view(view)
{
	IMetrics* pMetrics = gEnv->pCIGServices ? gEnv->pCIGServices->GetMetrics() : nullptr;
	if (!pMetrics)
	{
		return;
	}
	using Metrics::Metric;
	using Metrics::Unit;
	const Unit bitsPerSecond = static_cast<int>(Unit::COUNT) > 5 ? static_cast<Unit>(5) : Unit::none;
	m_gauges = {
		CreateLoadGauge(*pMetrics, "combined", "final", "Final DGS load score"),
		CreateLoadGauge(*pMetrics, "frame", "raw", "Raw frame time in seconds", Metric::frametime, Unit::seconds),
		CreateLoadGauge(*pMetrics, "processing", "raw", "Raw frame processing time in seconds", Metric::frametime, Unit::seconds),
		CreateLoadGauge(*pMetrics, "memory", "raw", "Raw process working set size in bytes", Metric::usage, Unit::bytes, "working_set"),
		CreateLoadGauge(*pMetrics, "memory", "raw", "Raw host total physical memory in bytes", Metric::usage, Unit::bytes, "total_physical"),
		CreateLoadGauge(*pMetrics, "cpu", "raw", "Raw cumulative process user CPU seconds", Metric::usage, Unit::seconds, "user"),
		CreateLoadGauge(*pMetrics, "cpu", "raw", "Raw cumulative process kernel CPU seconds", Metric::usage, Unit::seconds, "kernel"),
		CreateLoadGauge(*pMetrics, "bandwidth", "raw", "Raw receive bandwidth in bits per second", Metric::received, bitsPerSecond),
		CreateLoadGauge(*pMetrics, "bandwidth", "raw", "Raw sent bandwidth in bits per second", Metric::sent, bitsPerSecond),
		CreateLoadGauge(*pMetrics, "streaming", "raw", "Pending binds count for this connection", Metric::count),
		CreateLoadGauge(*pMetrics, "frame", "normalized", "Normalized frame load"),
		CreateLoadGauge(*pMetrics, "memory", "normalized", "Normalized memory load"),
		CreateLoadGauge(*pMetrics, "cpu", "normalized", "Normalized CPU load"),
		CreateLoadGauge(*pMetrics, "bandwidth", "normalized", "Normalized receive bandwidth load", Metric::received),
		CreateLoadGauge(*pMetrics, "bandwidth", "normalized", "Normalized sent bandwidth load", Metric::sent),
		CreateLoadGauge(*pMetrics, "streaming", "normalized", "PendingBinds / fullyBound ratio"),
		CreateLoadGauge(*pMetrics, "combined", "normalized", "Normalized combined load"),
		CreateLoadGauge(*pMetrics, "frame", "weighted", "Weighted normalized frame load"),
		CreateLoadGauge(*pMetrics, "memory", "weighted", "Weighted normalized memory load"),
		CreateLoadGauge(*pMetrics, "cpu", "weighted", "Weighted normalized CPU load"),
		CreateLoadGauge(*pMetrics, "bandwidth", "weighted", "Weighted normalized receive bandwidth load", Metric::received),
		CreateLoadGauge(*pMetrics, "bandwidth", "weighted", "Weighted normalized sent bandwidth load", Metric::sent),
		CreateLoadGauge(*pMetrics, "streaming", "weighted", "Final streaming load multiplier"),
		CreateLoadGauge(*pMetrics, "combined", "weighted", "Weighted normalized combined load")
	};
}

void CLoadCostCalculator::Publish(const SLoadCostMetrics& metrics) const
{
	cigTrace(static_cast<ESeverity>(7), { static_cast<ETraceTag>(226), static_cast<ETraceTag>(111) },
		"DGS Load Score Calculated", "frame=$$ memory=$$ cpu=$$ recv=$$ sent=$$ combined=$$ streaming=$$ final=$$",
		STraceScope::GetTraceId(), metrics.weightedFrame, metrics.weightedMemory, metrics.weightedCpu,
		metrics.weightedRecv, metrics.weightedSent, metrics.weightedCombined, metrics.streamingMultiplier, metrics.score);

	const double values[] = {
		metrics.score, metrics.frameSeconds, metrics.processingSeconds,
		static_cast<double>(metrics.workingSet), static_cast<double>(metrics.totalPhysical),
		metrics.userSeconds, metrics.kernelSeconds, metrics.recvBitsPerSecond, metrics.sentBitsPerSecond, metrics.pendingBinds,
		metrics.normalizedFrame, metrics.normalizedMemory, metrics.normalizedCpu, metrics.normalizedRecv,
		metrics.normalizedSent, metrics.normalizedStreaming, metrics.normalizedCombined,
		metrics.weightedFrame, metrics.weightedMemory, metrics.weightedCpu, metrics.weightedRecv,
		metrics.weightedSent, metrics.streamingMultiplier, metrics.weightedCombined
	};
	static_assert(sizeof(values) / sizeof(values[0]) == std::tuple_size<decltype(m_gauges)>::value);
	for (size_t index = 0; index < m_gauges.size(); ++index)
	{
		if (m_gauges[index])
		{
			m_gauges[index]->Set(values[index]);
		}
	}
}

SLoadCostReport CLoadCostCalculator::Calculate(uint32_t pendingBinds, uint32_t fullyBound)
{
	SLoadCostMetrics metrics;
	const float share = std::max(m_config.share.m_value, 0.0f);
	const STimerStats& timer = gEnv->pTimer->GetStats();
	const float target = static_cast<float>(timer.m_targetFrameTime.GetSecondsAsDouble());
	const float cpuFrameScale = metrics.MeasureFrame(static_cast<float>(timer.m_frameTime.GetSecondsAsDouble()),
		static_cast<float>(timer.m_processingTime.GetSecondsAsDouble()), target,
		m_config.frame_target_min.m_value, m_config.frame_sensitivity.m_value);

	LoadCostPlatform::ReadMemory(metrics);
	ICVar* pMaxRss = gEnv->pConsole ? gEnv->pConsole->GetCVar("sys_linux_trap_max_allowed_rss_usage_mb") : nullptr;
	metrics.MeasureMemory(share, pMaxRss ? pMaxRss->GetFVal() : 0.0f, m_config.memory_penalty_threshold.m_value,
		m_config.memory_penalty_growth.m_value, m_config.memory_penalty_sensitivity.m_value);

	if (LoadCostPlatform::ReadCpu(metrics))
	{
		const CTimeValue now = gEnv->pTimer->GetAsyncTime();
		const float elapsed = static_cast<float>((now - m_lastCpuTime).GetSecondsAsDouble());
		if (m_history.SampleCpu(metrics.userSeconds, metrics.kernelSeconds, elapsed, m_config.cpu_sample_min_interval.m_value,
			LoadCostPlatform::LogicalProcessors() * share, cpuFrameScale, m_config.cpu_sensitivity.m_value))
		{
			m_lastCpuTime = now;
		}
	}
	metrics.normalizedCpu = m_history.normalizedCpu;
	metrics.weightedCpu = m_history.weightedCpu;

	if (gEnv->pNetwork)
	{
		const SNetworkProfilingStats stats = gEnv->pNetwork->ReadProfilingStatistics();
		metrics.recvBitsPerSecond = stats.m_bandwidthStats.m_totalBitsPerSecondRecv;
		metrics.sentBitsPerSecond = stats.m_bandwidthStats.m_totalBitsPerSecondSent;
		const float blend = m_config.bandwidth_smoothing_blend.m_value;
		metrics.weightedRecv = SLoadCostHistory::SampleBandwidth(metrics.recvBitsPerSecond, share * m_config.bandwidth_recv_limit.m_value,
			m_config.bandwidth_recv_sensitivity.m_value, blend, m_history.smoothedRecv, metrics.normalizedRecv);
		metrics.weightedSent = SLoadCostHistory::SampleBandwidth(metrics.sentBitsPerSecond, share * m_config.bandwidth_sent_limit.m_value,
			m_config.bandwidth_send_sensitivity.m_value, blend, m_history.smoothedSent, metrics.normalizedSent);
	}
	metrics.MeasureStreaming(pendingBinds, fullyBound, m_config.streaming_min_binds.m_value, m_config.streaming_sensitivity.m_value);
	metrics.Combine(m_config.frame_sensitivity.m_value, m_config.memory_penalty_sensitivity.m_value, m_config.cpu_sensitivity.m_value,
		m_config.bandwidth_recv_sensitivity.m_value, m_config.bandwidth_send_sensitivity.m_value,
		m_config.combined_sensitivity.m_value, m_config.min_load.m_value);
	Publish(metrics);
	return { metrics.score, pendingBinds + fullyBound };
}

void CLoadCostCalculator::CalculateAndMaybeSend(uint32_t pendingBinds, uint32_t fullyBound)
{
	const SLoadCostReport report = Calculate(pendingBinds, fullyBound);
	const CTimeValue now = gEnv->pTimer->GetAsyncTime();
	const float elapsed = static_cast<float>((now - m_lastSendTime).GetSecondsAsDouble());
	if (!m_delivery.ShouldSend(report, elapsed, m_config.send_load_cost_interval.m_value,
		m_config.send_cost_tolerance.m_value, m_config.send_entity_tolerance.m_value))
	{
		return;
	}

	const cig::rmq::ESendResult result = m_view.SendMsg(
		static_cast<unsigned int>(ENetMsgType::LoadBalancingCost), false, sizeof(report),
		[report](CSerializedStreamWriter& writer)
		{
			writer.GetStream().WriteAlignedUInt32(report.ScoreBits());
			writer.GetStream().WriteAlignedUInt32(report.totalBinds);
		},
		[weakView = m_view.weak_from_this(), sequence = m_delivery.sequence + 1u](bool delivered)
		{
			if (std::shared_ptr<IReplicationView> owner = weakView.lock())
			{
				CReplicationViewNetworked* view = static_cast<CReplicationViewNetworked*>(owner.get());
				CLoadCostCalculator& calculator = *view->m_pLoadCostCalculator;
				calculator.m_delivery.OnDelivery(sequence, delivered, calculator.m_config.send_load_cost_num_retries.m_value);
			}
		});
	if (result != cig::rmq::ESendResult::Dropped)
	{
		m_lastSendTime = now;
		m_delivery.OnQueued(report);
	}
}
