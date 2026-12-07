#pragma once

#include "MemoryBufferQueue.h"
#include <CryCore/Assert/CigAssert.h>
#include <CrySystem/ICigProfile.h>
#include <CrySystem/ISystem.h>
#include <CrySystem/TimeValue.h>
#include <CrySystem/Trace/TraceScope.h>
#include <atomic>
#include <cstdint>
#include <new>
#include <utility>

enum EFunctorQueueTypes : int32_t
{
	eFQT_RemoteMethodCall = 0,
	eFQT_GameNetMessage = 1,
	eFQT_BindIndependentlyStreamable = 2,
	eFQT_UnbindIndependentlyStreamable = 3,
	eFQT_AutoStowPolicyEntityId = 4,
	eFQT_AutoStowPolicyHandle = 5,
	eFQT_Total = 6,
};

class CFunctorQueue
{
public:
	struct SExecuteContext
	{
		uint32_t m_numProcessedItems = 0;
		int64_t m_accumulatedLatencyTicks = 0;
	};

	class CQueueItemBase
	{
	public:
		explicit CQueueItemBase(CFunctorQueue* pQueue)
			: m_functorQueue(pQueue)
		{
		}

		virtual ~CQueueItemBase() = default;
		virtual bool Execute(SExecuteContext& ctx) = 0;

		CFunctorQueue* m_functorQueue = nullptr;
	};

	class CStopConsumer final : public CQueueItemBase
	{
	public:
		explicit CStopConsumer(CFunctorQueue* pQueue)
			: CQueueItemBase(pQueue)
		{
		}

		bool Execute(SExecuteContext&) override
		{
			return false;
		}
	};

	template <typename Functor>
	class CFunctorWrapper final : public CQueueItemBase
	{
	public:
		template <typename Fn>
		CFunctorWrapper(CFunctorQueue* pQueue, Fn&& functor)
			: CQueueItemBase(pQueue)
			, m_functor(std::forward<Fn>(functor))
			, m_enqueuedTicks(CryGetTicks())
			, m_traceId(STraceScope::GetTraceId())
		{
		}

		bool Execute(SExecuteContext& ctx) override
		{
			++ctx.m_numProcessedItems;
			const int64_t latencyTicks = CryGetTicks() - m_enqueuedTicks;
			if (latencyTicks > 0)
			{
				ctx.m_accumulatedLatencyTicks += latencyTicks;
			}

			bool bPushedTrace = false;
			for (uint8_t byteVal : m_traceId.uTraceId)
			{
				if (byteVal != 0)
				{
					bPushedTrace = true;
					STraceScope::Push(m_traceId);
					break;
				}
			}

			m_functor();

			if (bPushedTrace)
			{
				STraceScope::Pop();
			}

			return true;
		}

	private:
		Functor m_functor;
		int64_t m_enqueuedTicks = 0;
		STraceId m_traceId{};
	};

	explicit CFunctorQueue(const char* debugName);
	~CFunctorQueue();

	template <typename Functor>
	void Enqueue(Functor&& functor)
	{
		using WrapperType = CFunctorWrapper<std::decay_t<Functor>>;
		CMemoryBufferQueue::SMemoryBufferHeader* pBuffer = m_memoryBufferQueue.AllocateMemoryBuffer(sizeof(WrapperType));
		if (pBuffer != nullptr)
		{
			m_debugNumQueued.fetch_add(1, std::memory_order_relaxed);
			new (pBuffer + 1) WrapperType(this, std::forward<Functor>(functor));
			m_memoryBufferQueue.EnqueueMemoryBuffer(pBuffer);
		}
	}

	template <typename Functor>
	void Push(Functor&& functor)
	{
		Enqueue(std::forward<Functor>(functor));
	}

	bool Empty() const
	{
		return m_memoryBufferQueue.Empty();
	}

	void EnqueueStopConsumer();
	uint32_t Flush();
	uint32_t FlushWithTimeout(const CTimeValue& timeout);
	uint32_t FlushWithLimit(uint32_t limit);

private:
	void ReportFlushMetrics(const SExecuteContext& ctx);

	CMemoryBufferQueue m_memoryBufferQueue;
	const EStringHandle m_profileHandle;
	const CryStringT<char> m_debugName;
	CTimeValue m_lastMetricsReportTime;
	alignas(64) std::atomic<uint32_t> m_debugNumQueued{ 0 };
	alignas(64) std::atomic<uint32_t> m_debugNumStopConsumers{ 0 };
};
