#include "StdAfx.h"
#include "Stats.h"

#include <map>
#include <string>
#include <vector>

#include <CigServices/ICIGServices.h>
#include <CryCore/Assert/CigAssert.h>
#include <CryServices/IMetrics.h>
#include <CrySystem/ISystem.h>
#include <StartupConfig/ICigStartupConfig.h>
#include "Metrics/EntityStreamingMetrics.h"

namespace cig
{
	namespace eg
	{
		CIGCriticalSection CStats::m_lock;
		const std::vector<double> g_responseDelayBuckets;

		namespace
		{
			const char* QueryTypeToString(EQueryType type)
			{
				switch (type)
				{
				case EUniverseQuery:
					return "UniverseQuery";
				case EUnstreamableQuery:
					return "UnstreamableQuery";
				case EZoneQuery:
					return "ZoneQuery";
				case EUnstowQuery:
					return "UnstowQuery";
				case ECreationQuery:
					return "CreationQuery";
				default:
					CRY_ASSERT_MESSAGE(false, "Unknown query type");
					return "UnknownQuery";
				}
			}
		}

		CStats::CStats()
			: m_config(&gEnv->pStartupConfig->GetConfig<SServiceConfigMetrics>())
		{
		}

		CStats::SQuery::SQuery()
		{
			const SServiceConfigMetrics& config = gEnv->pStartupConfig->GetConfig<SServiceConfigMetrics>();
			if (config.module_eg_query.m_value == 0)
			{
				return;
			}

			IMetrics* pMetrics = gEnv->pCIGServices != nullptr ? gEnv->pCIGServices->GetMetrics() : nullptr;
			if (pMetrics == nullptr)
			{
				return;
			}

			m_pQueryCounter.reserve(5);
			m_pQueryResponseCounter.reserve(5);

			for (uint8_t i = 0; i < 5; ++i)
			{
				const char* szType = QueryTypeToString(static_cast<EQueryType>(i));

				m_pQueryCounter.emplace_back(pMetrics->CreateCounter(
					Metrics::Domain::eg_query,
					Metrics::Metric::outgoing,
					std::map<std::string, std::string>{ { "type", szType }, { "metric", "QueryCounter" } },
					"Counter of issued queries"));

				m_pQueryResponseCounter.emplace_back(pMetrics->CreateCounter(
					Metrics::Domain::eg_query,
					Metrics::Metric::incoming,
					std::map<std::string, std::string>{ { "type", szType }, { "metric", "QueryResponseCounter" } },
					"Counter of query responses"));

				m_pQueryResponseNodeCount.emplace_back(pMetrics->CreateCounter(
					Metrics::Domain::eg_query,
					Metrics::Metric::incoming,
					std::map<std::string, std::string>{ { "type", szType }, { "metric", "QueryResponseNodeCount" } },
					"Cointer of nodes per response"));

				m_pQueryCompleteCounter.emplace_back(pMetrics->CreateCounter(
					Metrics::Domain::eg_query,
					Metrics::Metric::incoming,
					std::map<std::string, std::string>{ { "type", szType }, { "metric", "QueryCompleteCounter" } },
					"Counter of queries completed"));

				m_pQueryCompleteNodeCount.emplace_back(pMetrics->CreateCounter(
					Metrics::Domain::eg_query,
					Metrics::Metric::incoming,
					std::map<std::string, std::string>{ { "type", szType }, { "metric", "QueryCompleteNodeCount" } },
					"Counter of nodes in a completed request"));

				m_pQueryCompletePartCount.emplace_back(pMetrics->CreateCounter(
					Metrics::Domain::eg_query,
					Metrics::Metric::incoming,
					std::map<std::string, std::string>{ { "type", szType }, { "metric", "QueryCompletePartCount" } },
					"Counter of parts to complete a query"));

				m_pQueryProcessingNodeCount.emplace_back(pMetrics->CreateCounter(
					Metrics::Domain::eg_query,
					Metrics::Metric::incoming,
					std::map<std::string, std::string>{ { "type", szType }, { "metric", "QueryProcessingNodeCount" } },
					"Counter of the number of nodes that are being processed"));

				m_pQueryProcessingSnapshotCount.emplace_back(pMetrics->CreateCounter(
					Metrics::Domain::eg_query,
					Metrics::Metric::incoming,
					std::map<std::string, std::string>{ { "type", szType }, { "metric", "QueryProcessingSnapshotCount" } },
					"Counter of the number of snapshots that are being processed"));

				m_pQueryProcessingEdgeCount.emplace_back(pMetrics->CreateCounter(
					Metrics::Domain::eg_query,
					Metrics::Metric::incoming,
					std::map<std::string, std::string>{ { "type", szType }, { "metric", "QueryProcessingEdgeCount" } },
					"Counter of the number of edges that are being processed"));
			}

			if (config.module_eg_query.m_value >= 2)
			{
				m_pQueryResultDelay = pMetrics->CreateHistogram(
					Metrics::Domain::eg_query,
					Metrics::Metric::incoming,
					std::map<std::string, std::string>{ { "metric", "QueryResultDelay" } },
					g_responseDelayBuckets,
					"Query result delay");

				m_pQueryResponseDelay = pMetrics->CreateHistogram(
					Metrics::Domain::eg_query,
					Metrics::Metric::incoming,
					std::map<std::string, std::string>{ { "metric", "QueryResponseDelay" } },
					g_responseDelayBuckets,
					"Query response delay");

				m_pQueryCompleteDelay = pMetrics->CreateHistogram(
					Metrics::Domain::eg_query,
					Metrics::Metric::incoming,
					std::map<std::string, std::string>{ { "metric", "QueryCompleteDelay" } },
					g_responseDelayBuckets,
					"Query complete delay");

				m_pQueryProcessingDelay = pMetrics->CreateHistogram(
					Metrics::Domain::eg_query,
					Metrics::Metric::incoming,
					std::map<std::string, std::string>{ { "metric", "QueryProcessingDelay" } },
					g_responseDelayBuckets,
					"Query processing delay");

				m_pQuerySnapshotProcessingDelay = pMetrics->CreateHistogram(
					Metrics::Domain::eg_query,
					Metrics::Metric::incoming,
					std::map<std::string, std::string>{ { "metric", "QuerySnapshotProcessingDelay" } },
					g_responseDelayBuckets,
					"Query snapshot processing delay");

				m_pQueryNodeProcessingDelay = pMetrics->CreateHistogram(
					Metrics::Domain::eg_query,
					Metrics::Metric::incoming,
					std::map<std::string, std::string>{ { "metric", "QueryNodeProcessingDelay" } },
					g_responseDelayBuckets,
					"Query node processing delay");

				m_pQueryEdgeProcessingDelay = pMetrics->CreateHistogram(
					Metrics::Domain::eg_query,
					Metrics::Metric::incoming,
					std::map<std::string, std::string>{ { "metric", "QueryEdgeProcessingDelay" } },
					g_responseDelayBuckets,
					"Query edge processing delay");
			}

			m_doneInit = true;
		}

		void CStats::OnQuerySend(EQueryType type)
		{
			if (m_query.m_doneInit)
			{
				m_query.m_pQueryCounter[static_cast<size_t>(type)]->Increment();
			}
		}

		void CStats::OnQueryResponse(EQueryType type, uint32_t partNodeCount, CTimeValue timeSinceLastPart)
		{
			if (m_query.m_doneInit)
			{
				const size_t idx = static_cast<size_t>(type);
				m_query.m_pQueryResponseCounter[idx]->Increment();
				m_query.m_pQueryResponseNodeCount[idx]->Increment(static_cast<double>(partNodeCount));
				if (m_query.m_pQueryResponseDelay != nullptr)
				{
					m_query.m_pQueryResponseDelay->Observe(static_cast<float>(timeSinceLastPart.GetSecondsAsDouble()));
				}
			}
		}

		void CStats::OnQueryComplete(EQueryType type, uint32_t nodeCount, uint32_t parts, CTimeValue inflightTime)
		{
			if (m_query.m_doneInit)
			{
				const size_t idx = static_cast<size_t>(type);
				m_query.m_pQueryCompleteCounter[idx]->Increment();
				m_query.m_pQueryCompletePartCount[idx]->Increment(static_cast<double>(parts));
				m_query.m_pQueryCompleteNodeCount[idx]->Increment(static_cast<double>(nodeCount));
				if (m_query.m_pQueryCompleteDelay != nullptr)
				{
					m_query.m_pQueryCompleteDelay->Observe(static_cast<float>(inflightTime.GetSecondsAsDouble()));
				}
			}
		}

		void CStats::OnQueryProcessingComplete(
			EQueryType type,
			uint32_t nodeCount,
			uint32_t snapshotCount,
			uint32_t edgeCount,
			CTimeValue snapshotProcessingTime,
			CTimeValue nodeProcessingTime,
			CTimeValue edgeProcessingTime,
			CTimeValue processingTime)
		{
			if (m_query.m_doneInit)
			{
				const size_t idx = static_cast<size_t>(type);
				m_query.m_pQueryProcessingNodeCount[idx]->Increment(static_cast<double>(nodeCount));
				m_query.m_pQueryProcessingSnapshotCount[idx]->Increment(static_cast<double>(snapshotCount));
				m_query.m_pQueryProcessingEdgeCount[idx]->Increment(static_cast<double>(edgeCount));
				if (m_query.m_pQueryNodeProcessingDelay != nullptr)
				{
					m_query.m_pQueryNodeProcessingDelay->Observe(static_cast<float>(nodeProcessingTime.GetSecondsAsDouble()));
				}
				if (m_query.m_pQuerySnapshotProcessingDelay != nullptr)
				{
					m_query.m_pQuerySnapshotProcessingDelay->Observe(static_cast<float>(snapshotProcessingTime.GetSecondsAsDouble()));
				}
				if (m_query.m_pQueryEdgeProcessingDelay != nullptr)
				{
					m_query.m_pQueryEdgeProcessingDelay->Observe(static_cast<float>(edgeProcessingTime.GetSecondsAsDouble()));
				}
				if (m_query.m_pQueryProcessingDelay != nullptr)
				{
					m_query.m_pQueryProcessingDelay->Observe(static_cast<float>(processingTime.GetSecondsAsDouble()));
				}
			}
		}

		void CStats::OnQueryResult(CTimeValue timeSinceFirstRequest)
		{
			if (m_query.m_doneInit && m_query.m_pQueryResultDelay != nullptr)
			{
				m_query.m_pQueryResultDelay->Observe(static_cast<float>(timeSinceFirstRequest.GetSecondsAsDouble()));
			}
		}
	}
}
