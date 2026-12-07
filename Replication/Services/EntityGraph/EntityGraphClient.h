#pragma once

#include <memory>
#include <CryCore/CigServices/CFuture.h>
#include <CryCore/Error/CigError.h>

struct ICompletionQueueProvider;
struct IStreamingResultHandler;

template <typename TService>
class CAsyncClient;

namespace sc
{
	namespace internal
	{
		namespace services
		{
			namespace entitygraph
			{
				namespace v1
				{
					class EntityGraphService;
				}
			}
		}
	}
}

class CEntityGraphClient
{
public:
	struct SStreamingResultHandlerWrapper
	{
		std::unique_ptr<IStreamingResultHandler> m_pResultHandler;
		CPromise<CigError> m_promise;
	};

private:
	std::shared_ptr<ICompletionQueueProvider> m_pCompletionQueue;
	std::unique_ptr<CAsyncClient<sc::internal::services::entitygraph::v1::EntityGraphService>> m_pClient;
};
