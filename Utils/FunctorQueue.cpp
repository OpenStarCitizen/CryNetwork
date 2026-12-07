#include "StdAfx.h"
#include "FunctorQueue.h"
#include <CryCIGBackend/ICryCIGBackend.h>
#include <CryCIGBackend/IMetricsService.h>
#include <CryCore/Assert/CigAssert.h>
#include <CrySystem/ITimer.h>
#include <CrySystem/Trace/CIGTrace.h>
#include <new>

static EStringHandle FetchQueueProfileHandle(const char* debugName)
{
	if (gEnv->pCigProfile == nullptr)
	{
		return EStringHandle{};
	}
	return gEnv->pCigProfile->FetchScopeHandle("Flush %s", debugName);
}

CFunctorQueue::CFunctorQueue(const char* debugName)
	: m_profileHandle(FetchQueueProfileHandle(debugName))
	, m_debugName(debugName)
	, m_lastMetricsReportTime(gEnv->pTimer->GetAsyncTime())
{
	CRY_ASSERT(m_profileHandle != EStringHandle::INVALID);
}

CFunctorQueue::~CFunctorQueue()
{
	while (true)
	{
		CMemoryBufferQueue::SMemoryBufferHeader* pBuffer = m_memoryBufferQueue.DequeueMemoryBuffer();
		if (pBuffer == nullptr)
		{
			break;
		}
		CQueueItemBase* pItem = reinterpret_cast<CQueueItemBase*>(pBuffer + 1);
		pItem->~CQueueItemBase();
		CMemoryBufferQueue::ReleaseMemoryBuffer(pBuffer);
	}
}

void CFunctorQueue::EnqueueStopConsumer()
{
	CMemoryBufferQueue::SMemoryBufferHeader* pBuffer = m_memoryBufferQueue.AllocateMemoryBuffer(sizeof(CStopConsumer));
	if (pBuffer != nullptr)
	{
		m_debugNumQueued.fetch_add(1, std::memory_order_relaxed);
		new (pBuffer + 1) CStopConsumer(this);
		m_debugNumStopConsumers.fetch_add(1, std::memory_order_relaxed);
		m_memoryBufferQueue.EnqueueMemoryBuffer(pBuffer);
	}
}

uint32_t CFunctorQueue::Flush()
{
	CIG_PROFILE_SCOPE(m_profileHandle);

	SExecuteContext ctx{};
	bool bContinue = true;
	do
	{
		CMemoryBufferQueue::SMemoryBufferHeader* pBuffer = m_memoryBufferQueue.DequeueMemoryBuffer();
		if (pBuffer == nullptr)
		{
			break;
		}
		CQueueItemBase* pItem = reinterpret_cast<CQueueItemBase*>(pBuffer + 1);
		bContinue = pItem->Execute(ctx);
		pItem->~CQueueItemBase();
		CMemoryBufferQueue::ReleaseMemoryBuffer(pBuffer);
	} while (bContinue);

	ReportFlushMetrics(ctx);
	return ctx.m_numProcessedItems;
}

uint32_t CFunctorQueue::FlushWithTimeout(const CTimeValue& timeout)
{
	if (gEnv->pTimer == nullptr)
	{
		return 0;
	}

	CIG_PROFILE_SCOPE(m_profileHandle);

	const CTimeValue deadline = gEnv->pTimer->GetAsyncTime() + timeout;
	SExecuteContext ctx{};
	do
	{
		CMemoryBufferQueue::SMemoryBufferHeader* pBuffer = m_memoryBufferQueue.DequeueMemoryBuffer();
		if (pBuffer == nullptr)
		{
			break;
		}
		CQueueItemBase* pItem = reinterpret_cast<CQueueItemBase*>(pBuffer + 1);
		const bool bContinue = pItem->Execute(ctx);
		pItem->~CQueueItemBase();
		CMemoryBufferQueue::ReleaseMemoryBuffer(pBuffer);
		if (!bContinue)
		{
			break;
		}
	} while ((deadline - gEnv->pTimer->GetAsyncTime()).GetValue() >= 0);

	ReportFlushMetrics(ctx);
	return ctx.m_numProcessedItems;
}

uint32_t CFunctorQueue::FlushWithLimit(uint32_t limit)
{
	CIG_PROFILE_SCOPE(m_profileHandle);

	SExecuteContext ctx{};
	while (ctx.m_numProcessedItems < limit)
	{
		CMemoryBufferQueue::SMemoryBufferHeader* pBuffer = m_memoryBufferQueue.DequeueMemoryBuffer();
		if (pBuffer == nullptr)
		{
			break;
		}
		CQueueItemBase* pItem = reinterpret_cast<CQueueItemBase*>(pBuffer + 1);
		const bool bContinue = pItem->Execute(ctx);
		pItem->~CQueueItemBase();
		CMemoryBufferQueue::ReleaseMemoryBuffer(pBuffer);
		if (!bContinue)
		{
			break;
		}
	}

	ReportFlushMetrics(ctx);
	return ctx.m_numProcessedItems;
}

void CFunctorQueue::ReportFlushMetrics(const SExecuteContext& ctx)
{
	const uint32_t numQueued = m_debugNumQueued.load(std::memory_order_relaxed);
	const uint32_t numStops = m_debugNumStopConsumers.load(std::memory_order_relaxed);
	const uint32_t numProcessed = ctx.m_numProcessedItems;

	float aveLatencyMs = 0.0f;
	if (numProcessed != 0)
	{
		const double latencySeconds = gEnv->pTimer->TicksToSeconds(ctx.m_accumulatedLatencyTicks);
		aveLatencyMs = static_cast<float>(latencySeconds * 1000.0) / static_cast<float>(numProcessed);
	}

	CIG_PROFILE_TAG_INTEGER("Flushed Funcs:", numProcessed);
	CIG_PROFILE_TAG_INTEGER("Qd. Funcs:", numQueued);
	CIG_PROFILE_TAG_INTEGER("Qd. Stops:", numStops);
	CIG_PROFILE_TAG_FLOAT("Ave. Latency(ms):", aveLatencyMs);

	const CTimeValue now = gEnv->pTimer->GetAsyncTime();
	if ((now - m_lastMetricsReportTime).GetSecondsAsDouble() >= 30.0)
	{
		m_lastMetricsReportTime = now;

		if (gEnv->pCryCIGBackend != nullptr)
		{
			IMetricsService* pMetricsService = gEnv->pCryCIGBackend->MetricsService();
			if (pMetricsService != nullptr)
			{
				CryStringT<char> baseName;
				pMetricsService->GetPrefix(baseName);
				baseName += "net.func_queues.";
				baseName += m_debugName;

				pMetricsService->IncrementCounter((baseName + ".flushed").c_str(), numProcessed, 1.0f);
				pMetricsService->IncrementCounter((baseName + ".qfuncs").c_str(), numQueued, 1.0f);
				pMetricsService->IncrementCounter((baseName + ".qstops").c_str(), numStops, 1.0f);
				pMetricsService->IncrementCounter((baseName + ".latency").c_str(), static_cast<uint64_t>(aveLatencyMs), 1.0f);
			}
		}

		CIG_TRACE_LOG(
			eSeverity_Notice,
			{ eTT_Network, eTT_Config, eTT_Crash, eTT_Perf },
			"Functor Queue Stats",
			"Name: $$, flushed: $$, qfuncs: $$, qstops: $$, latency(ms) $$",
			cigTraceFld_text<cigTraceFldDef_Name>(m_debugName.c_str()),
			cig_trace::details::SField_ulong<cigTraceFldDef_Count>(numProcessed),
			cig_trace::details::SField_ulong<cigTraceFldDef_Count>(numQueued),
			cig_trace::details::SField_ulong<cigTraceFldDef_Count>(numStops),
			cig_trace::details::SField_float<cigTraceFldDef_Float>("latency", aveLatencyMs));
	}
}
