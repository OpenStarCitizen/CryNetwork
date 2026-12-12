#include "StdAfx.h"
#include <CryNetwork/IShardSupervisorService.h>
#include "ContextEstablisher.h"

#include <cstring>
#include <utility>

#include "NetCVars.h"
#include "Replication/ReplicationDefs.h"

namespace
{
	const char* TaskResultToString(CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>& taskResult)
	{
		if (taskResult)
		{
			switch (taskResult.GetSuccess())
			{
			case IContextEstablishTask::EResult::Finished:
				return "Finished";
			case IContextEstablishTask::EResult::Busy:
				return "Busy";
			default:
				return "Invalid Enum";
			}
		}

		return taskResult.GetError().m_debugReason.c_str();
	}

	bool IsTraceIdValid(const STraceId& traceId)
	{
		for (size_t i = 0; i < sizeof(traceId.uTraceId); ++i)
		{
			if (traceId.uTraceId[i] != 0)
			{
				return true;
			}
		}

		return false;
	}
}

CContextEstablisher::CContextEstablisher(CryStringT<char>&& name, const char* pszSessionGuid)
	: m_name(std::move(name))
	, m_sessionGuid(pszSessionGuid)
	, m_tasks()
	, m_currentTaskItr(m_tasks.end())
	, m_pSpan()
	, m_pCETSpan()
	, m_lastBlockingDialogCount(0)
	, m_bHasStarted(false)
	, m_bStepToBlockedByState(false)
{
}

void CContextEstablisher::AddTask(EContextViewState state, _smart_ptr<IContextEstablishTask> pTask)
{
	if (m_currentTaskItr == m_tasks.end())
	{
		m_tasks.emplace(state, std::move(pTask));
	}
	else
	{
		CRY_ASSERT_MESSAGE(false, "Can only be called during initialization");
	}
}

void CContextEstablisher::AddTaskAtStart(EContextViewState state, _smart_ptr<IContextEstablishTask> pTask)
{
	if (m_currentTaskItr == m_tasks.end())
	{
		m_tasks.emplace_hint(m_tasks.lower_bound(state), state, std::move(pTask));
	}
	else
	{
		CRY_ASSERT_MESSAGE(false, "Can only be called during initialization");
	}
}

void CContextEstablisher::AddTaskAtStartWithoutTimeOut(EContextViewState state, _smart_ptr<IContextEstablishTask> pTask)
{
	if (m_currentTaskItr == m_tasks.end())
	{
		std::multimap<EContextViewState, STask>::iterator inserted = m_tasks.emplace_hint(m_tasks.lower_bound(state), state, std::move(pTask));
		inserted->second.m_disableDefaultTimeOut = true;
	}
	else
	{
		CRY_ASSERT_MESSAGE(false, "Can only be called during initialization");
	}
}

void CContextEstablisher::Start()
{
	if (m_bHasStarted || m_currentTaskItr != m_tasks.end())
	{
		CRY_ASSERT_MESSAGE(false, "Can only be called during initialization");
		return;
	}

	m_pSpan = STraceContext::CreateSpan(static_cast<STraceContext::type_new>(0), "CContextEstablisher: %s", m_name.c_str());

	bool pushedTrace = false;
	if (IsTraceIdValid(m_pSpan->traceId))
	{
		STraceScope::Push(m_pSpan->traceId);
		pushedTrace = true;
	}

	m_pSpan->StartSpan(true);

	cigTrace(
		static_cast<ESeverity>(5),
		{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(95) },
		"CContextEstablisherStart",
		"Starting '$$' Context Establisher",
		m_name.c_str());

	m_currentTaskItr = m_tasks.begin();
	m_bHasStarted = true;

	if (pushedTrace)
	{
		STraceScope::Pop();
	}
}

CigResult<EContextEstablisherTickResult, SDisconnectionInfo> CContextEstablisher::StepTo(EContextViewState targetState)
{
	if (!m_bHasStarted)
	{
		Start();
	}

	bool pushedEstablisherTrace = false;
	if (m_pSpan != nullptr && IsTraceIdValid(m_pSpan->traceId))
	{
		STraceScope::Push(m_pSpan->traceId);
		pushedEstablisherTrace = true;
	}

	CTimeValue now = gEnv->pTimer->GetAsyncTime();

	while (m_currentTaskItr != m_tasks.end())
	{
		const EContextViewState taskState = m_currentTaskItr->first;
		STask& task = m_currentTaskItr->second;

		if (taskState > targetState)
		{
			if (!m_bStepToBlockedByState)
			{
				const char* pMapName = nullptr;
				const char* pGameRulesName = nullptr;
				GetMapNameAndGameRules(&pMapName, &pGameRulesName);

				cigTrace(
					static_cast<ESeverity>(5),
					{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(95), static_cast<ETraceTag>(113) },
					"Context Establisher Blocked",
					"establisher=\"$$\" taskname=\"$$\" state=$$($$) map=\"$$\" gamerules=\"$$\" sessionId=\"$$\"",
					cigTraceFld_text<cigTraceFldDef_Text>(m_name.c_str()),
					cigTraceFld_text<cigTraceFldDef_Name>(task.m_pTask->GetName()),
					cigTraceFld_text<cigTraceFldDef_State>(SerializedMetaDataEnumLookupFromValue(static_cast<int64_t>(taskState), SSerializedMetaData<EContextViewState>::nameMap, static_cast<size_t>(eCVS_NUM_STATES))),
					cigTraceFld_ulong<cigTraceFldDef_UInt>(static_cast<unsigned int>(taskState)),
					cigTraceFld_text<cigTraceFldDef_Mapname>(pMapName),
					cigTraceFld_text<cigTraceFldDef_Gamerules>(pGameRulesName),
					cigTraceFld_text<cigTraceFldDef_SessionId>(m_sessionGuid.c_str()));

				m_bStepToBlockedByState = true;
			}

			if (pushedEstablisherTrace)
			{
				STraceScope::Pop();
			}

			return CigResult<EContextEstablisherTickResult, SDisconnectionInfo>::MakeSuccess(static_cast<EContextEstablisherTickResult>(0));
		}

		if (m_bStepToBlockedByState)
		{
			const char* pMapName = nullptr;
			const char* pGameRulesName = nullptr;
			GetMapNameAndGameRules(&pMapName, &pGameRulesName);

			cigTrace(
				static_cast<ESeverity>(5),
				{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(95), static_cast<ETraceTag>(113) },
				"Context Establisher Unblocked",
				"establisher=\"$$\" taskname=\"$$\" state=$$($$) map=\"$$\" gamerules=\"$$\" sessionId=\"$$\"",
				cigTraceFld_text<cigTraceFldDef_Text>(m_name.c_str()),
				cigTraceFld_text<cigTraceFldDef_Name>(task.m_pTask->GetName()),
				cigTraceFld_text<cigTraceFldDef_State>(SerializedMetaDataEnumLookupFromValue(static_cast<int64_t>(taskState), SSerializedMetaData<EContextViewState>::nameMap, static_cast<size_t>(eCVS_NUM_STATES))),
				cigTraceFld_ulong<cigTraceFldDef_UInt>(static_cast<unsigned int>(taskState)),
				cigTraceFld_text<cigTraceFldDef_Mapname>(pMapName),
				cigTraceFld_text<cigTraceFldDef_Gamerules>(pGameRulesName),
				cigTraceFld_text<cigTraceFldDef_SessionId>(m_sessionGuid.c_str()));

			m_bStepToBlockedByState = false;
		}

		if (task.m_numRuns == 0)
		{
			task.m_timeStarted = now;
			CTimeValue warnInterval;
			warnInterval.SetSeconds(CNetCVars::Get().net_context_establisher_warn_seconds);
			task.m_timeNextWarning = now + warnInterval;

			m_pCETSpan = STraceContext::CreateSpan(static_cast<STraceContext::type_new>(0), "CET: %s", task.m_pTask->GetName());

			cigTrace(
				static_cast<ESeverity>(5),
				{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(95) },
				"CContextEstablisherStepStart",
				"Starting CET '$$' Context Establisher. TraceID: $$",
				task.m_pTask->GetName(),
				m_pCETSpan->traceId.ToString().c_str());

			bool pushedStepTrace = false;
			if (IsTraceIdValid(m_pCETSpan->traceId))
			{
				STraceScope::Push(m_pCETSpan->traceId);
				pushedStepTrace = true;
			}

			m_pCETSpan->StartSpan(true);
			m_pSpan->Log("Starting CET Step '%s' with TraceID %s", task.m_pTask->GetName(), m_pCETSpan->traceId.ToString().c_str());
			m_lastBlockingDialogCount = gEnv->pSystem->GetBlockingDialogCount();

			if (pushedStepTrace)
			{
				STraceScope::Pop();
			}
		}
		else
		{
			const unsigned int blockingDialogCount = gEnv->pSystem->GetBlockingDialogCount();
			const bool isGamePausedForSaveLoad = (gEnv->pGame != nullptr && gEnv->pGame->IsPausedForSaveLoad());
			if (isGamePausedForSaveLoad || blockingDialogCount > m_lastBlockingDialogCount || gEnv->pSystem->IsInBlockingDialog())
			{
				task.m_timeoutOffset += gEnv->pTimer->GetFrameTime();
			}
			m_lastBlockingDialogCount = blockingDialogCount;
		}

		float errorTimeoutSeconds = CNetCVars::Get().net_context_establisher_error_seconds;
		if (errorTimeoutSeconds > 0.0f)
		{
			if (taskState == static_cast<EContextViewState>(6))
			{
				errorTimeoutSeconds = CNetCVars::Get().net_context_establisher_seeding_error_seconds;
			}
			else if (taskState == static_cast<EContextViewState>(7))
			{
				errorTimeoutSeconds = CNetCVars::Get().net_context_establisher_populate_error_seconds;
			}
		}

		const CTimeValue runningTime = now - (task.m_timeStarted + task.m_timeoutOffset);

		bool pushedStepTrace = false;
		if (m_pCETSpan != nullptr && IsTraceIdValid(m_pCETSpan->traceId))
		{
			STraceScope::Push(m_pCETSpan->traceId);
			pushedStepTrace = true;
		}

		CigResult<IContextEstablishTask::EResult, SDisconnectionInfo> taskResult = CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeSuccess(IContextEstablishTask::EResult::Busy);
		{
			CIG_PROFILE_SECTION(task.m_pTask->GetSubsystem(), "CET: %s", task.m_pTask->GetName());
			taskResult = task.m_pTask->Step(taskState, task.m_numRuns, runningTime);
		}

		++task.m_numRuns;

		if (CNetCVars::Get().net_force_cet_failure_name != nullptr && strcmp(CNetCVars::Get().net_force_cet_failure_name, task.m_pTask->GetName()) == 0)
		{
			CryLogAlways("Forcing CET failure at %s", task.m_pTask->GetName());
			taskResult = CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>::MakeError(SDisconnectionInfo(41000, "%s", "Forced CET failure"));
		}

		if (!taskResult)
		{
			const ESeverity severity = static_cast<ESeverity>(CNetCVars::Get().net_force_cet_crash_on_failure > 0 ? 2 : 3);
			TaskTrace(severity, "ContextEstablisherTaskFailed", "CET failed", taskResult);

			if (pushedStepTrace)
			{
				STraceScope::Pop();
			}
			if (pushedEstablisherTrace)
			{
				STraceScope::Pop();
			}

			return CigResult<EContextEstablisherTickResult, SDisconnectionInfo>::MakeError(std::move(taskResult.GetError()));
		}

		switch (taskResult.GetSuccess())
		{
		case IContextEstablishTask::EResult::Finished:
		{
			task.m_timeFinished = now;
			TaskTrace(static_cast<ESeverity>(5), "ContextEstablisherTaskFinished", "CET completed", taskResult);
			++m_currentTaskItr;
			break;
		}
		case IContextEstablishTask::EResult::Busy:
		{
			CTimeValue errorTimeout;
			errorTimeout.SetSeconds(errorTimeoutSeconds);

			if (errorTimeoutSeconds > 0.0f && runningTime > errorTimeout && !task.m_disableDefaultTimeOut)
			{
				TaskTrace(static_cast<ESeverity>(3), "ContextEstablisherTaskDefaultTimeout", "CET default timed out", taskResult);
				const char* statusStr = TaskResultToString(taskResult);
				const char* stateStr = SerializedMetaDataEnumLookupFromValue(static_cast<int64_t>(taskState), SSerializedMetaData<EContextViewState>::nameMap, static_cast<size_t>(eCVS_NUM_STATES));

				SDisconnectionInfo info(
					41000,
					"CET default timed out - establisher=\"%s\" task=\"%s\" runningSecs=%f state=%s(%d) status=\"%s\"",
					m_name.c_str(),
					task.m_pTask->GetName(),
					static_cast<float>(runningTime.GetSecondsAsDouble()),
					stateStr,
					static_cast<int>(taskState),
					statusStr);

				if (pushedStepTrace)
				{
					STraceScope::Pop();
				}
				if (pushedEstablisherTrace)
				{
					STraceScope::Pop();
				}

				return CigResult<EContextEstablisherTickResult, SDisconnectionInfo>::MakeError(std::move(info));
			}

			if (now > task.m_timeNextWarning)
			{
				CTimeValue warnInterval;
				warnInterval.SetSeconds(CNetCVars::Get().net_context_establisher_warn_seconds);
				task.m_timeNextWarning = now + warnInterval;
				TaskTrace(static_cast<ESeverity>(5), "CContextEstablisherTaskLongWait", "CET running for a long time", taskResult);
			}

			if (pushedStepTrace)
			{
				STraceScope::Pop();
			}
			if (pushedEstablisherTrace)
			{
				STraceScope::Pop();
			}

			return CigResult<EContextEstablisherTickResult, SDisconnectionInfo>::MakeSuccess(static_cast<EContextEstablisherTickResult>(0));
		}
		default:
			CryFatalError("CET returned invalid value %d", static_cast<int>(taskResult.GetSuccess()));
			break;
		}

		if (pushedStepTrace)
		{
			STraceScope::Pop();
		}
	}

	DoneTrace(static_cast<ESeverity>(5), "Context Establisher Done");

	if (pushedEstablisherTrace)
	{
		STraceScope::Pop();
	}

	return CigResult<EContextEstablisherTickResult, SDisconnectionInfo>::MakeSuccess(static_cast<EContextEstablisherTickResult>(1));
}

void CContextEstablisher::TaskTrace(ESeverity severity, const char* eventName, const char* message, CigResult<IContextEstablishTask::EResult, SDisconnectionInfo>& taskResult) const
{
	if (m_currentTaskItr == m_tasks.end())
	{
		return;
	}

	const EContextViewState taskState = m_currentTaskItr->first;
	const STask& task = m_currentTaskItr->second;

	const CTimeValue now = gEnv->pTimer->GetAsyncTime();
	const CTimeValue runningTime = now - (task.m_timeStarted + task.m_timeoutOffset);

	const char* pMapName = nullptr;
	const char* pGameRulesName = nullptr;
	GetMapNameAndGameRules(&pMapName, &pGameRulesName);

	cigTrace(
		severity,
		{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(95), static_cast<ETraceTag>(113) },
		eventName,
		"establisher=\"$$\" message=\"$$\" taskname=\"$$\" state=$$($$) status=\"$$\" runningTime=$$ timeoutOffset=$$ numRuns=$$ map=\"$$\" gamerules=\"$$\" sessionId=\"$$\"",
		cigTraceFld_text<cigTraceFldDef_Text>(m_name.c_str()),
		cigTraceFld_text<cigTraceFldDef_Message>(message),
		cigTraceFld_text<cigTraceFldDef_Name>(task.m_pTask->GetName()),
		cigTraceFld_text<cigTraceFldDef_State>(SerializedMetaDataEnumLookupFromValue(static_cast<int64_t>(taskState), SSerializedMetaData<EContextViewState>::nameMap, static_cast<size_t>(eCVS_NUM_STATES))),
		cigTraceFld_ulong<cigTraceFldDef_UInt>(static_cast<unsigned int>(taskState)),
		cigTraceFld_text<cigTraceFldDef_Text>(TaskResultToString(taskResult)),
		cigTraceFld_float<cigTraceFldDef_Seconds>(static_cast<float>(runningTime.GetSecondsAsDouble())),
		cigTraceFld_float<cigTraceFldDef_Seconds>(static_cast<float>(task.m_timeoutOffset.GetSecondsAsDouble())),
		cigTraceFld_ulong<cigTraceFldDef_Count>(task.m_numRuns),
		cigTraceFld_text<cigTraceFldDef_Mapname>(pMapName),
		cigTraceFld_text<cigTraceFldDef_Gamerules>(pGameRulesName),
		cigTraceFld_text<cigTraceFldDef_SessionId>(m_sessionGuid.c_str()));
}

void CContextEstablisher::DoneTrace(ESeverity severity, const char* eventName) const
{
	if (m_tasks.empty())
	{
		return;
	}

	const CTimeValue totalTime = std::prev(m_tasks.end())->second.m_timeFinished - m_tasks.begin()->second.m_timeStarted;

	const char* pMapName = nullptr;
	const char* pGameRulesName = nullptr;
	GetMapNameAndGameRules(&pMapName, &pGameRulesName);

	cigTrace(
		severity,
		{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(95), static_cast<ETraceTag>(113) },
		eventName,
		"establisher=\"$$\" runningTime=$$ map=\"$$\" gamerules=\"$$\" sessionId=\"$$\"",
		cigTraceFld_text<cigTraceFldDef_Name>(m_name.c_str()),
		cigTraceFld_float<cigTraceFldDef_Seconds>(static_cast<float>(totalTime.GetSecondsAsDouble())),
		cigTraceFld_text<cigTraceFldDef_Mapname>(pMapName),
		cigTraceFld_text<cigTraceFldDef_Gamerules>(pGameRulesName),
		cigTraceFld_text<cigTraceFldDef_SessionId>(m_sessionGuid.c_str()));
}

void CContextEstablisher::GetMapNameAndGameRules(const char** ppMapName, const char** ppGameRulesName) const
{
	const char* pMapName = nullptr;
	const char* pGameRulesName = nullptr;

	if (gEnv->bDedicated)
	{
		ICIGServicesInternal* pServicesInternal = gEnv->pCIGServices->GetInternal();
		IShardSupervisorService* pShardSupervisor = pServicesInternal->GetShardSupervisorService();
		if (pShardSupervisor != nullptr)
		{
			pMapName = pShardSupervisor->GetMapName();
			pGameRulesName = pShardSupervisor->GetGameMode();
			if (pMapName != nullptr && pGameRulesName != nullptr)
			{
				*ppMapName = pMapName;
				*ppGameRulesName = pGameRulesName;
				return;
			}
		}
	}

	if (gEnv->pConsole != nullptr)
	{
		ICVar* pMapCVar = gEnv->pConsole->GetCVar("sv_map");
		if (pMapCVar != nullptr)
		{
			pMapName = pMapCVar->GetString();
		}

		ICVar* pGameRulesCVar = gEnv->pConsole->GetCVar("sv_gamerules");
		if (pGameRulesCVar != nullptr)
		{
			pGameRulesName = pGameRulesCVar->GetString();
		}
	}

	*ppMapName = (pMapName != nullptr) ? pMapName : "<no map>";
	*ppGameRulesName = (pGameRulesName != nullptr) ? pGameRulesName : "<no gamerules>";
}

STraceId CContextEstablisher::GetCurrentTraceId() const
{
	if (m_pCETSpan != nullptr)
	{
		return m_pCETSpan->traceId;
	}
	if (m_pSpan != nullptr)
	{
		return m_pSpan->traceId;
	}
	return STraceScope::GetTraceId();
}
