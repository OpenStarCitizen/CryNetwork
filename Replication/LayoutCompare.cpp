#include "StdAfx.h"
#include "Replication/LayoutCompare.h"

#include <EASTL/algorithm.h>
#include <EASTL/span.h>
#include <EASTL/vector.h>
#include <CryCore/Algo/DiffMyers.h>
#include <CryCore/Assert/CryAssert.h>
#include <CryCore/Containers/PhmapAdapter.h>
#include <CryCore/Function/CigTemporaryFunction.h>
#include <CryEntitySystem/IEntityComponentSystem.h>
#include <CryNetwork/INetwork.h>
#include <CrySerialization/ISerializedRegistry.h>
#include <CrySystem/ISystem.h>
#include <CrySystem/Profiling/CigProfile.h>
#include <CrySystem/Trace/CigTrace.h>

namespace
{
	const uint16_t INVALID_TOKEN_ID = 0xFFFFu;
}

class CTokenMoveContext
{
public:
	CTokenMoveContext(
		const eastl::span<const CSerializedEntityLayout::SToken>& remoteTokens,
		const eastl::span<const CSerializedEntityLayout::SToken>& localTokens)
		: m_remoteTokens(remoteTokens)
		, m_localTokens(localTokens)
	{
	}

	static bool AreTokensEqual(
		const CSerializedEntityLayout::SToken& lhs,
		const CSerializedEntityLayout::SToken& rhs);

	void CacheTokenMoves(
		const eastl::vector<cig::SDiffEdit<const CSerializedEntityLayout::SToken>, eastl::allocator>& edits);

	template <typename TRemoteSpan, typename TLhs, typename TRhs>
	bool CompareIndexedTokens(const TRemoteSpan& remoteSpan, const TLhs& lhs, const TRhs& rhs);

private:
	eastl::span<const CSerializedEntityLayout::SToken> m_remoteTokens;
	eastl::span<const CSerializedEntityLayout::SToken> m_localTokens;
	cig::phmap_adapter::node_hash_set<uint32_t, cig::hash<uint32_t>, cig::equal_to<uint32_t>, eastl::allocator> m_knownTokenMoves;
	eastl::vector<const CSerializedEntityLayout::SToken*, eastl::allocator> m_deletedFromRemote;
	eastl::vector<const CSerializedEntityLayout::SToken*, eastl::allocator> m_insertedToLocal;
};

bool CTokenMoveContext::AreTokensEqual(
	const CSerializedEntityLayout::SToken& lhs,
	const CSerializedEntityLayout::SToken& rhs)
{
	return lhs.m_nameHash == rhs.m_nameHash
		&& lhs.m_maxOwners == rhs.m_maxOwners
		&& lhs.m_preferredOwner == rhs.m_preferredOwner
		&& lhs.m_isServerOnly == rhs.m_isServerOnly;
}

void CTokenMoveContext::CacheTokenMoves(
	const eastl::vector<cig::SDiffEdit<const CSerializedEntityLayout::SToken>, eastl::allocator>& edits)
{
	m_deletedFromRemote.resize(m_remoteTokens.size(), nullptr);
	m_insertedToLocal.resize(m_localTokens.size(), nullptr);

	for (const cig::SDiffEdit<const CSerializedEntityLayout::SToken>& edit : edits)
	{
		switch (edit.m_type)
		{
			case cig::EDiffEditType::Keep:
			{
				const uint16_t remoteIndex = static_cast<uint16_t>(edit.m_pOriginal - m_remoteTokens.data());
				const uint16_t localIndex = static_cast<uint16_t>(edit.m_pFinal - m_localTokens.data());
				const uint32_t key = (static_cast<uint32_t>(remoteIndex) << 16) | localIndex;
				m_knownTokenMoves.emplace(key);
				break;
			}
			case cig::EDiffEditType::Insert:
			{
				const uint16_t localIndex = static_cast<uint16_t>(edit.m_pFinal - m_localTokens.data());
				m_insertedToLocal[localIndex] = edit.m_pFinal;
				break;
			}
			case cig::EDiffEditType::Delete:
			{
				const uint16_t remoteIndex = static_cast<uint16_t>(edit.m_pOriginal - m_remoteTokens.data());
				m_deletedFromRemote[remoteIndex] = edit.m_pOriginal;
				break;
			}
			case cig::EDiffEditType::Replace:
			{
				const uint16_t remoteIndex = static_cast<uint16_t>(edit.m_pOriginal - m_remoteTokens.data());
				const uint16_t localIndex = static_cast<uint16_t>(edit.m_pFinal - m_localTokens.data());
				const uint32_t key = (static_cast<uint32_t>(remoteIndex) << 16) | localIndex;
				m_knownTokenMoves.emplace(key);
				break;
			}
			default:
			{
				break;
			}
		}
	}
}

template <typename TRemoteSpan, typename TLhs, typename TRhs>
bool CTokenMoveContext::CompareIndexedTokens(const TRemoteSpan& remoteSpan, const TLhs& lhs, const TRhs& rhs)
{
	const uint16_t lhsTokenId = lhs.m_tokenId;
	const uint16_t rhsTokenId = rhs.m_tokenId;
	if (m_knownTokenMoves.empty())
	{
		CRY_ASSERT(m_deletedFromRemote.empty());
		CRY_ASSERT(m_insertedToLocal.empty());
		return lhsTokenId == rhsTokenId;
	}

	const bool lhsIsRemote = (&lhs >= remoteSpan.data()) && (&lhs < (remoteSpan.data() + remoteSpan.size()));
	const bool rhsIsRemote = (&rhs >= remoteSpan.data()) && (&rhs < (remoteSpan.data() + remoteSpan.size()));
	CRY_ASSERT(lhsIsRemote != rhsIsRemote);

	const uint16_t remoteIndex = lhsIsRemote ? lhsTokenId : rhsTokenId;
	const uint16_t localIndex = lhsIsRemote ? rhsTokenId : lhsTokenId;

	if (remoteIndex >= m_remoteTokens.size())
	{
		CRY_ASSERT(remoteIndex == INVALID_TOKEN_ID);
		return remoteIndex == localIndex;
	}

	if (localIndex >= m_localTokens.size())
	{
		CRY_ASSERT(localIndex == INVALID_TOKEN_ID);
		return false;
	}

	const uint32_t key = (static_cast<uint32_t>(remoteIndex) << 16) | localIndex;
	if (!m_knownTokenMoves.contains(key))
	{
		const CSerializedEntityLayout::SToken* pDeleted = m_deletedFromRemote[remoteIndex];
		const CSerializedEntityLayout::SToken* pInserted = m_insertedToLocal[localIndex];
		if (pDeleted == nullptr || pInserted == nullptr || !AreTokensEqual(*pDeleted, *pInserted))
		{
			return false;
		}
		m_knownTokenMoves.emplace(key);
		m_deletedFromRemote[remoteIndex] = nullptr;
		m_insertedToLocal[localIndex] = nullptr;
	}
	return true;
}

template <
	typename TEdits,
	typename TOnKeep,
	typename TOnDelete,
	typename TOnInsert,
	typename TOnReplace,
	typename TOnMissingEntries>
static uint32_t OutputDiffs(
	TEdits edits,
	const TOnKeep& onKeep,
	const TOnDelete& onDelete,
	const TOnInsert& onInsert,
	const TOnReplace& onReplace,
	const TOnMissingEntries& onMissingEntries)
{
	typedef typename TEdits::value_type TEdit;

	uint32_t diffCount = 0;
	bool shouldLogNextKeep = false;
	const TEdit* pLastPrintedEdit = nullptr;
	const TEdit* pLastSkippedKeep = nullptr;

	for (const TEdit& edit : edits)
	{
		if (pLastSkippedKeep != nullptr && edit.m_type != cig::EDiffEditType::Keep)
		{
			if (pLastPrintedEdit < (pLastSkippedKeep + 1))
			{
				onMissingEntries();
			}
			onKeep(*pLastSkippedKeep);
			pLastSkippedKeep = nullptr;
			pLastPrintedEdit = &edit;
		}

		if (edit.m_type != cig::EDiffEditType::Keep)
		{
			switch (edit.m_type)
			{
				case cig::EDiffEditType::Insert:
				{
					onInsert(edit);
					++diffCount;
					shouldLogNextKeep = true;
					break;
				}
				case cig::EDiffEditType::Delete:
				{
					onDelete(edit);
					++diffCount;
					shouldLogNextKeep = true;
					break;
				}
				case cig::EDiffEditType::Replace:
				{
					onReplace(edit);
					++diffCount;
					shouldLogNextKeep = true;
					break;
				}
				default:
				{
					break;
				}
			}
		}
		else if (shouldLogNextKeep)
		{
			onKeep(edit);
			pLastSkippedKeep = nullptr;
			pLastPrintedEdit = &edit;
			shouldLogNextKeep = false;
		}
		else
		{
			pLastSkippedKeep = &edit;
		}
	}

	if (diffCount != 0 && pLastSkippedKeep != nullptr)
	{
		onMissingEntries();
	}

	return diffCount;
}

static const char* LookupSerializedTypeName(uint32_t typeId)
{
	if (ISerializedRegistry* pRegistry = gEnv->pSystem->GetISerializedRegistry())
	{
		if (const SSerializedTypeInfo* pTypeInfo = pRegistry->GetTypeInfo(typeId))
		{
			return pTypeInfo->m_name;
		}
	}
	return "Unknown";
}

static const char* LookupComponentName(uint16_t componentIndex)
{
	if (IEntityComponentSystem* pECS = gEnv->pEntityComponentSystem)
	{
		return pECS->GetComponentName(componentIndex);
	}
	return "UNKNOWN";
}

static uint32_t CompareTokens(
	CTokenMoveContext& tokenMoveContext,
	const eastl::span<const CSerializedEntityLayout::SToken>& remoteTokens,
	const eastl::span<const CSerializedEntityLayout::SToken>& localTokens,
	INetworkComponentPtr_NoSpawnChecks pNetworkComponent,
	cigFld::ContentList& contentListOut)
{
	CIG_PROFILE_SECTION(PROFILE_NETWORK, "CompareTokens");

	const eastl::vector<cig::SDiffEdit<const CSerializedEntityLayout::SToken>, eastl::allocator> edits =
		cig::DiffMyers(
			remoteTokens,
			localTokens,
			CigTemporaryFunction<bool(const CSerializedEntityLayout::SToken&, const CSerializedEntityLayout::SToken&)>(
				&CTokenMoveContext::AreTokensEqual));

	typedef cig::SDiffEdit<const CSerializedEntityLayout::SToken> TTokenEdit;

	uint32_t diffCount = OutputDiffs(
		edits,
		[&contentListOut, &remoteTokens, &localTokens, pNetworkComponent](const TTokenEdit& edit)
		{
			const uint64_t remoteIndex = static_cast<uint16_t>(edit.m_pOriginal - remoteTokens.data());
			const uint64_t localIndex = static_cast<uint16_t>(edit.m_pFinal - localTokens.data());
			const CSerializedEntityLayout::SToken& token = *edit.m_pFinal;
			const INetworkComponent::SDebugTokenInfo* pDebugInfo = pNetworkComponent->GetTokenDebugInfo(static_cast<uint16_t>(localIndex));
			const char* szTokenName = pDebugInfo != nullptr ? pDebugInfo->m_szName : "UNKNOWN";
			const char* szComponentName = pDebugInfo != nullptr ? LookupComponentName(pDebugInfo->m_componentIndex) : "UNKNOWN";
			contentListOut.Add(
				"= Token $$ Component $$ Index[Remote=$$ Local=$$] NameHash[$$] MaxOwners[$$] PreferredOwner[$$] IsServerOnly[$$] UNCHANGED",
				cigTraceFld_text<cigTraceFldDef_Text>("TokenName", szTokenName),
				cigTraceFld_text<cigTraceFldDef_Text>("ComponentName", szComponentName),
				cig_trace::details::SField_ulong<cigTraceFldDef_ULong>(nullptr, remoteIndex),
				cig_trace::details::SField_ulong<cigTraceFldDef_ULong>(nullptr, localIndex),
				cig_trace::details::SField_ulong<cigTraceFldDef_UInt>("NameHash", token.m_nameHash),
				cig_trace::details::SField_ulong<cigTraceFldDef_UInt>("MaxOwners", token.m_maxOwners),
				cig_trace::details::SField_ulong<cigTraceFldDef_UInt>("PreferredOwner", static_cast<uint32_t>(token.m_preferredOwner)),
				cig_trace::details::SField_boolean<cigTraceFldDef_Boolean>(nullptr, token.m_isServerOnly));
		},
		[&contentListOut, &remoteTokens, pNetworkComponent](const TTokenEdit& edit)
		{
			const uint64_t remoteIndex = static_cast<uint16_t>(edit.m_pOriginal - remoteTokens.data());
			const CSerializedEntityLayout::SToken& token = *edit.m_pOriginal;
			contentListOut.Add(
				"- Token Index[Remote=$$] NameHash[$$] MaxOwners[$$] PreferredOwner[$$] IsServerOnly[$$] MISSING",
				cig_trace::details::SField_ulong<cigTraceFldDef_ULong>(nullptr, remoteIndex),
				cig_trace::details::SField_ulong<cigTraceFldDef_UInt>("NameHash", token.m_nameHash),
				cig_trace::details::SField_ulong<cigTraceFldDef_UInt>("MaxOwners", token.m_maxOwners),
				cig_trace::details::SField_ulong<cigTraceFldDef_UInt>("PreferredOwner", static_cast<uint32_t>(token.m_preferredOwner)),
				cig_trace::details::SField_boolean<cigTraceFldDef_Boolean>(nullptr, token.m_isServerOnly));
		},
		[&contentListOut, &localTokens, pNetworkComponent](const TTokenEdit& edit)
		{
			const uint64_t localIndex = static_cast<uint16_t>(edit.m_pFinal - localTokens.data());
			const CSerializedEntityLayout::SToken& token = *edit.m_pFinal;
			const INetworkComponent::SDebugTokenInfo* pDebugInfo = pNetworkComponent->GetTokenDebugInfo(static_cast<uint16_t>(localIndex));
			const char* szTokenName = pDebugInfo != nullptr ? pDebugInfo->m_szName : "UNKNOWN";
			const char* szComponentName = pDebugInfo != nullptr ? LookupComponentName(pDebugInfo->m_componentIndex) : "UNKNOWN";
			contentListOut.Add(
				"+ Token $$ Component $$ Index[Local=$$] NameHash[$$] MaxOwners[$$] PreferredOwner[$$] IsServerOnly[$$] ADDED",
				cigTraceFld_text<cigTraceFldDef_Text>("TokenName", szTokenName),
				cigTraceFld_text<cigTraceFldDef_Text>("ComponentName", szComponentName),
				cig_trace::details::SField_ulong<cigTraceFldDef_ULong>(nullptr, localIndex),
				cig_trace::details::SField_ulong<cigTraceFldDef_UInt>("NameHash", token.m_nameHash),
				cig_trace::details::SField_ulong<cigTraceFldDef_UInt>("MaxOwners", token.m_maxOwners),
				cig_trace::details::SField_ulong<cigTraceFldDef_UInt>("PreferredOwner", static_cast<uint32_t>(token.m_preferredOwner)),
				cig_trace::details::SField_boolean<cigTraceFldDef_Boolean>(nullptr, token.m_isServerOnly));
		},
		[&contentListOut, &remoteTokens, &localTokens, pNetworkComponent](const TTokenEdit& edit)
		{
			const uint64_t remoteIndex = static_cast<uint16_t>(edit.m_pOriginal - remoteTokens.data());
			const uint64_t localIndex = static_cast<uint16_t>(edit.m_pFinal - localTokens.data());
			const CSerializedEntityLayout::SToken& remoteToken = *edit.m_pOriginal;
			const CSerializedEntityLayout::SToken& localToken = *edit.m_pFinal;
			const INetworkComponent::SDebugTokenInfo* pDebugInfo = pNetworkComponent->GetTokenDebugInfo(static_cast<uint16_t>(localIndex));
			const char* szTokenName = pDebugInfo != nullptr ? pDebugInfo->m_szName : "UNKNOWN";
			const char* szComponentName = pDebugInfo != nullptr ? LookupComponentName(pDebugInfo->m_componentIndex) : "UNKNOWN";
			contentListOut.Add(
				"! Token $$ Component $$ Index[Remote=$$ Local=$$] NameHash[Remote=$$ Local=$$] MaxOwners[Remote=$$ Local=$$] PreferredOwner[Remote=$$ Local=$$] IsServerOnly[Remote=$$ Local=$$] REPLACED",
				cigTraceFld_text<cigTraceFldDef_Text>("TokenName", szTokenName),
				cigTraceFld_text<cigTraceFldDef_Text>("ComponentName", szComponentName),
				cig_trace::details::SField_ulong<cigTraceFldDef_ULong>(nullptr, remoteIndex),
				cig_trace::details::SField_ulong<cigTraceFldDef_ULong>(nullptr, localIndex),
				cig_trace::details::SField_ulong<cigTraceFldDef_UInt>("NameHash", remoteToken.m_nameHash),
				cig_trace::details::SField_ulong<cigTraceFldDef_UInt>("NameHash", localToken.m_nameHash),
				cig_trace::details::SField_ulong<cigTraceFldDef_UInt>("MaxOwners", remoteToken.m_maxOwners),
				cig_trace::details::SField_ulong<cigTraceFldDef_UInt>("MaxOwners", localToken.m_maxOwners),
				cig_trace::details::SField_ulong<cigTraceFldDef_UInt>("PreferredOwner", static_cast<uint32_t>(remoteToken.m_preferredOwner)),
				cig_trace::details::SField_ulong<cigTraceFldDef_UInt>("PreferredOwner", static_cast<uint32_t>(localToken.m_preferredOwner)),
				cig_trace::details::SField_boolean<cigTraceFldDef_Boolean>(nullptr, remoteToken.m_isServerOnly),
				cig_trace::details::SField_boolean<cigTraceFldDef_Boolean>(nullptr, localToken.m_isServerOnly));
		},
		[&contentListOut]()
		{
			contentListOut.Add("...");
		});

	if (diffCount != 0)
	{
		tokenMoveContext.CacheTokenMoves(edits);
	}

	return diffCount;
}

static uint32_t CompareVariables(
	CTokenMoveContext& tokenMoveContext,
	const eastl::span<const CSerializedEntityLayout::SVariable>& remoteVariables,
	const eastl::span<const CSerializedEntityLayout::SVariable>& localVariables,
	INetworkComponentPtr_NoSpawnChecks pNetworkComponent,
	cigFld::ContentList& contentListOut)
{
	CIG_PROFILE_SECTION(PROFILE_NETWORK, "CompareVariables");

	const eastl::vector<cig::SDiffEdit<const CSerializedEntityLayout::SVariable>, eastl::allocator> edits =
		cig::DiffMyers(
			remoteVariables,
			localVariables,
			CigTemporaryFunction<bool(const CSerializedEntityLayout::SVariable&, const CSerializedEntityLayout::SVariable&)>(
				[&tokenMoveContext, &remoteVariables](
					const CSerializedEntityLayout::SVariable& lhs,
					const CSerializedEntityLayout::SVariable& rhs)
				{
					return lhs.m_nameHash == rhs.m_nameHash
						&& lhs.m_typeId == rhs.m_typeId
						&& lhs.m_filterFlags == rhs.m_filterFlags
						&& tokenMoveContext.CompareIndexedTokens(remoteVariables, lhs, rhs);
				}));

	typedef cig::SDiffEdit<const CSerializedEntityLayout::SVariable> TVariableEdit;

	return OutputDiffs(
		edits,
		[&contentListOut, &remoteVariables, &localVariables, pNetworkComponent](const TVariableEdit& edit)
		{
			const uint64_t remoteIndex = static_cast<uint16_t>(edit.m_pOriginal - remoteVariables.data());
			const uint64_t localIndex = static_cast<uint16_t>(edit.m_pFinal - localVariables.data());
			const CSerializedEntityLayout::SVariable& var = *edit.m_pFinal;
			const INetworkComponent::SDebugVariableInfo* pDebugInfo = pNetworkComponent->GetVariableDebugInfo(static_cast<uint16_t>(localIndex));
			const char* szVariableName = pDebugInfo != nullptr ? pDebugInfo->m_szName : "UNKNOWN";
			const char* szComponentName = pDebugInfo != nullptr ? LookupComponentName(pDebugInfo->m_componentIndex) : "UNKNOWN";
			const char* szTypeName = LookupSerializedTypeName(var.m_typeId);
			contentListOut.Add(
				"= Variable $$ Component $$ Index[Remote=$$ Local=$$] NameHash[$$] TypeId[$$($$)] FilterFlags[$$] TokenId[$$] UNCHANGED",
				cigTraceFld_text<cigTraceFldDef_Text>("VariableName", szVariableName),
				cigTraceFld_text<cigTraceFldDef_Text>("ComponentName", szComponentName),
				cig_trace::details::SField_ulong<cigTraceFldDef_ULong>(nullptr, remoteIndex),
				cig_trace::details::SField_ulong<cigTraceFldDef_ULong>(nullptr, localIndex),
				cig_trace::details::SField_ulong<cigTraceFldDef_UInt>("NameHash", var.m_nameHash),
				cig_trace::details::SField_ulong<cigTraceFldDef_UInt>("TypeId", var.m_typeId),
				cigTraceFld_text<cigTraceFldDef_Text>("TypeName", szTypeName),
				cig_trace::details::SField_ulong<cigTraceFldDef_UInt>("FilterFlags", var.m_filterFlags),
				cig_trace::details::SField_ulong<cigTraceFldDef_UInt>("TokenId", var.m_tokenId));
		},
		[&contentListOut, &remoteVariables, pNetworkComponent](const TVariableEdit& edit)
		{
			const uint64_t remoteIndex = static_cast<uint16_t>(edit.m_pOriginal - remoteVariables.data());
			const CSerializedEntityLayout::SVariable& var = *edit.m_pOriginal;
			const char* szTypeName = LookupSerializedTypeName(var.m_typeId);
			contentListOut.Add(
				"- Variable Index[Remote=$$] NameHash[$$] TypeId[$$($$)] FilterFlags[$$] TokenId[$$] MISSING",
				cig_trace::details::SField_ulong<cigTraceFldDef_ULong>(nullptr, remoteIndex),
				cig_trace::details::SField_ulong<cigTraceFldDef_UInt>("NameHash", var.m_nameHash),
				cig_trace::details::SField_ulong<cigTraceFldDef_UInt>("TypeId", var.m_typeId),
				cigTraceFld_text<cigTraceFldDef_Text>("TypeName", szTypeName),
				cig_trace::details::SField_ulong<cigTraceFldDef_UInt>("FilterFlags", var.m_filterFlags),
				cig_trace::details::SField_ulong<cigTraceFldDef_UInt>("TokenId", var.m_tokenId));
		},
		[&contentListOut, &localVariables, pNetworkComponent](const TVariableEdit& edit)
		{
			const uint64_t localIndex = static_cast<uint16_t>(edit.m_pFinal - localVariables.data());
			const CSerializedEntityLayout::SVariable& var = *edit.m_pFinal;
			const INetworkComponent::SDebugVariableInfo* pDebugInfo = pNetworkComponent->GetVariableDebugInfo(static_cast<uint16_t>(localIndex));
			const char* szVariableName = pDebugInfo != nullptr ? pDebugInfo->m_szName : "UNKNOWN";
			const char* szComponentName = pDebugInfo != nullptr ? LookupComponentName(pDebugInfo->m_componentIndex) : "UNKNOWN";
			const char* szTypeName = LookupSerializedTypeName(var.m_typeId);
			contentListOut.Add(
				"+ Variable $$ Component $$ Index[Local=$$] NameHash[$$] TypeId[$$($$)] FilterFlags[$$] TokenId[$$] ADDED",
				cigTraceFld_text<cigTraceFldDef_Text>("VariableName", szVariableName),
				cigTraceFld_text<cigTraceFldDef_Text>("ComponentName", szComponentName),
				cig_trace::details::SField_ulong<cigTraceFldDef_ULong>(nullptr, localIndex),
				cig_trace::details::SField_ulong<cigTraceFldDef_UInt>("NameHash", var.m_nameHash),
				cig_trace::details::SField_ulong<cigTraceFldDef_UInt>("TypeId", var.m_typeId),
				cigTraceFld_text<cigTraceFldDef_Text>("TypeName", szTypeName),
				cig_trace::details::SField_ulong<cigTraceFldDef_UInt>("FilterFlags", var.m_filterFlags),
				cig_trace::details::SField_ulong<cigTraceFldDef_UInt>("TokenId", var.m_tokenId));
		},
		[&contentListOut, &remoteVariables, &localVariables, pNetworkComponent](const TVariableEdit& edit)
		{
			const uint64_t remoteIndex = static_cast<uint16_t>(edit.m_pOriginal - remoteVariables.data());
			const uint64_t localIndex = static_cast<uint16_t>(edit.m_pFinal - localVariables.data());
			const CSerializedEntityLayout::SVariable& remoteVar = *edit.m_pOriginal;
			const CSerializedEntityLayout::SVariable& localVar = *edit.m_pFinal;
			const INetworkComponent::SDebugVariableInfo* pDebugInfo = pNetworkComponent->GetVariableDebugInfo(static_cast<uint16_t>(localIndex));
			const char* szVariableName = pDebugInfo != nullptr ? pDebugInfo->m_szName : "UNKNOWN";
			const char* szComponentName = pDebugInfo != nullptr ? LookupComponentName(pDebugInfo->m_componentIndex) : "UNKNOWN";
			const char* szRemoteTypeName = LookupSerializedTypeName(remoteVar.m_typeId);
			const char* szLocalTypeName = LookupSerializedTypeName(localVar.m_typeId);
			contentListOut.Add(
				"! Variable $$ Component $$ Index[Remote=$$ Local=$$] NameHash[Remote=$$ Local=$$] TypeId[Remote=$$($$) Local=$$($$)] FilterFlags[Remote=$$ Local=$$] TokenId[Remote=$$ Local=$$] REPLACED",
				cigTraceFld_text<cigTraceFldDef_Text>("VariableName", szVariableName),
				cigTraceFld_text<cigTraceFldDef_Text>("ComponentName", szComponentName),
				cig_trace::details::SField_ulong<cigTraceFldDef_ULong>(nullptr, remoteIndex),
				cig_trace::details::SField_ulong<cigTraceFldDef_ULong>(nullptr, localIndex),
				cig_trace::details::SField_ulong<cigTraceFldDef_UInt>("NameHash", remoteVar.m_nameHash),
				cig_trace::details::SField_ulong<cigTraceFldDef_UInt>("NameHash", localVar.m_nameHash),
				cig_trace::details::SField_ulong<cigTraceFldDef_UInt>("TypeId", remoteVar.m_typeId),
				cigTraceFld_text<cigTraceFldDef_Text>("TypeName", szRemoteTypeName),
				cig_trace::details::SField_ulong<cigTraceFldDef_UInt>("TypeId", localVar.m_typeId),
				cigTraceFld_text<cigTraceFldDef_Text>("TypeName", szLocalTypeName),
				cig_trace::details::SField_ulong<cigTraceFldDef_UInt>("FilterFlags", remoteVar.m_filterFlags),
				cig_trace::details::SField_ulong<cigTraceFldDef_UInt>("FilterFlags", localVar.m_filterFlags),
				cig_trace::details::SField_ulong<cigTraceFldDef_UInt>("TokenId", remoteVar.m_tokenId),
				cig_trace::details::SField_ulong<cigTraceFldDef_UInt>("TokenId", localVar.m_tokenId));
		},
		[&contentListOut]()
		{
			contentListOut.Add("...");
		});
}

static uint32_t CompareRemoteMethods(
	CTokenMoveContext& tokenMoveContext,
	const eastl::span<const CSerializedEntityLayout::SRemoteMethod>& remoteRMs,
	const eastl::span<const CSerializedEntityLayout::SRemoteMethod>& localRMs,
	INetworkComponentPtr_NoSpawnChecks pNetworkComponent,
	cigFld::ContentList& contentListOut)
{
	CIG_PROFILE_SECTION(PROFILE_NETWORK, "CompareRemoteMethods");

	const eastl::vector<cig::SDiffEdit<const CSerializedEntityLayout::SRemoteMethod>, eastl::allocator> edits =
		cig::DiffMyers(
			remoteRMs,
			localRMs,
			CigTemporaryFunction<bool(const CSerializedEntityLayout::SRemoteMethod&, const CSerializedEntityLayout::SRemoteMethod&)>(
				[&tokenMoveContext, &remoteRMs](
					const CSerializedEntityLayout::SRemoteMethod& lhs,
					const CSerializedEntityLayout::SRemoteMethod& rhs)
				{
					return lhs.m_nameHash == rhs.m_nameHash
						&& lhs.m_typeId == rhs.m_typeId
						&& lhs.m_direction == rhs.m_direction
						&& tokenMoveContext.CompareIndexedTokens(remoteRMs, lhs, rhs);
				}));

	typedef cig::SDiffEdit<const CSerializedEntityLayout::SRemoteMethod> TRMEdit;

	return OutputDiffs(
		edits,
		[&contentListOut, &remoteRMs, &localRMs, pNetworkComponent](const TRMEdit& edit)
		{
			const uint64_t remoteIndex = static_cast<uint16_t>(edit.m_pOriginal - remoteRMs.data());
			const uint64_t localIndex = static_cast<uint16_t>(edit.m_pFinal - localRMs.data());
			const CSerializedEntityLayout::SRemoteMethod& method = *edit.m_pFinal;
			const INetworkComponent::SDebugRemoteMethodInfo* pDebugInfo = pNetworkComponent->GetRemoteMethodDebugInfo(static_cast<uint16_t>(localIndex));
			const char* szMethodName = pDebugInfo != nullptr ? pDebugInfo->m_szName : "UNKNOWN";
			const char* szComponentName = pDebugInfo != nullptr ? LookupComponentName(pDebugInfo->m_componentIndex) : "UNKNOWN";
			const char* szTypeName = LookupSerializedTypeName(method.m_typeId);
			contentListOut.Add(
				"= Method $$ Component $$ Index[Remote=$$ Local=$$] NameHash[$$] TypeId[$$($$)] Direction[$$] TokenId[$$] UNCHANGED",
				cigTraceFld_text<cigTraceFldDef_Text>("MethodName", szMethodName),
				cigTraceFld_text<cigTraceFldDef_Text>("ComponentName", szComponentName),
				cig_trace::details::SField_ulong<cigTraceFldDef_ULong>(nullptr, remoteIndex),
				cig_trace::details::SField_ulong<cigTraceFldDef_ULong>(nullptr, localIndex),
				cig_trace::details::SField_ulong<cigTraceFldDef_UInt>("NameHash", method.m_nameHash),
				cig_trace::details::SField_ulong<cigTraceFldDef_UInt>("TypeId", method.m_typeId),
				cigTraceFld_text<cigTraceFldDef_Text>("TypeName", szTypeName),
				cig_trace::details::SField_ulong<cigTraceFldDef_UInt>("Direction", static_cast<uint32_t>(method.m_direction)),
				cig_trace::details::SField_ulong<cigTraceFldDef_UInt>("TokenId", method.m_tokenId));
		},
		[&contentListOut, &remoteRMs, pNetworkComponent](const TRMEdit& edit)
		{
			const uint64_t remoteIndex = static_cast<uint16_t>(edit.m_pOriginal - remoteRMs.data());
			const CSerializedEntityLayout::SRemoteMethod& method = *edit.m_pOriginal;
			const char* szTypeName = LookupSerializedTypeName(method.m_typeId);
			contentListOut.Add(
				"- Method Index[Remote=$$] NameHash[$$] TypeId[$$($$)] Direction[$$] TokenId[$$] MISSING",
				cig_trace::details::SField_ulong<cigTraceFldDef_ULong>(nullptr, remoteIndex),
				cig_trace::details::SField_ulong<cigTraceFldDef_UInt>("NameHash", method.m_nameHash),
				cig_trace::details::SField_ulong<cigTraceFldDef_UInt>("TypeId", method.m_typeId),
				cigTraceFld_text<cigTraceFldDef_Text>("TypeName", szTypeName),
				cig_trace::details::SField_ulong<cigTraceFldDef_UInt>("Direction", static_cast<uint32_t>(method.m_direction)),
				cig_trace::details::SField_ulong<cigTraceFldDef_UInt>("TokenId", method.m_tokenId));
		},
		[&contentListOut, &localRMs, pNetworkComponent](const TRMEdit& edit)
		{
			const uint64_t localIndex = static_cast<uint16_t>(edit.m_pFinal - localRMs.data());
			const CSerializedEntityLayout::SRemoteMethod& method = *edit.m_pFinal;
			const INetworkComponent::SDebugRemoteMethodInfo* pDebugInfo = pNetworkComponent->GetRemoteMethodDebugInfo(static_cast<uint16_t>(localIndex));
			const char* szMethodName = pDebugInfo != nullptr ? pDebugInfo->m_szName : "UNKNOWN";
			const char* szComponentName = pDebugInfo != nullptr ? LookupComponentName(pDebugInfo->m_componentIndex) : "UNKNOWN";
			const char* szTypeName = LookupSerializedTypeName(method.m_typeId);
			contentListOut.Add(
				"+ Method $$ Component $$ Index[Local=$$] NameHash[$$] TypeId[$$($$)] Direction[$$] TokenId[$$] ADDED",
				cigTraceFld_text<cigTraceFldDef_Text>("MethodName", szMethodName),
				cigTraceFld_text<cigTraceFldDef_Text>("ComponentName", szComponentName),
				cig_trace::details::SField_ulong<cigTraceFldDef_ULong>(nullptr, localIndex),
				cig_trace::details::SField_ulong<cigTraceFldDef_UInt>("NameHash", method.m_nameHash),
				cig_trace::details::SField_ulong<cigTraceFldDef_UInt>("TypeId", method.m_typeId),
				cigTraceFld_text<cigTraceFldDef_Text>("TypeName", szTypeName),
				cig_trace::details::SField_ulong<cigTraceFldDef_UInt>("Direction", static_cast<uint32_t>(method.m_direction)),
				cig_trace::details::SField_ulong<cigTraceFldDef_UInt>("TokenId", method.m_tokenId));
		},
		[&contentListOut, &remoteRMs, &localRMs, pNetworkComponent](const TRMEdit& edit)
		{
			const uint64_t remoteIndex = static_cast<uint16_t>(edit.m_pOriginal - remoteRMs.data());
			const uint64_t localIndex = static_cast<uint16_t>(edit.m_pFinal - localRMs.data());
			const CSerializedEntityLayout::SRemoteMethod& remoteMethod = *edit.m_pOriginal;
			const CSerializedEntityLayout::SRemoteMethod& localMethod = *edit.m_pFinal;
			const INetworkComponent::SDebugRemoteMethodInfo* pDebugInfo = pNetworkComponent->GetRemoteMethodDebugInfo(static_cast<uint16_t>(localIndex));
			const char* szMethodName = pDebugInfo != nullptr ? pDebugInfo->m_szName : "UNKNOWN";
			const char* szComponentName = pDebugInfo != nullptr ? LookupComponentName(pDebugInfo->m_componentIndex) : "UNKNOWN";
			const char* szRemoteTypeName = LookupSerializedTypeName(remoteMethod.m_typeId);
			const char* szLocalTypeName = LookupSerializedTypeName(localMethod.m_typeId);
			contentListOut.Add(
				"! Method $$ Component $$ Index[Remote=$$ Local=$$] NameHash[Remote=$$ Local=$$] TypeId[Remote=$$($$) Local=$$($$)] Direction[Remote=$$ Local=$$] TokenId[Remote=$$ Local=$$] REPLACED",
				cigTraceFld_text<cigTraceFldDef_Text>("MethodName", szMethodName),
				cigTraceFld_text<cigTraceFldDef_Text>("ComponentName", szComponentName),
				cig_trace::details::SField_ulong<cigTraceFldDef_ULong>(nullptr, remoteIndex),
				cig_trace::details::SField_ulong<cigTraceFldDef_ULong>(nullptr, localIndex),
				cig_trace::details::SField_ulong<cigTraceFldDef_UInt>("NameHash", remoteMethod.m_nameHash),
				cig_trace::details::SField_ulong<cigTraceFldDef_UInt>("NameHash", localMethod.m_nameHash),
				cig_trace::details::SField_ulong<cigTraceFldDef_UInt>("TypeId", remoteMethod.m_typeId),
				cigTraceFld_text<cigTraceFldDef_Text>("TypeName", szRemoteTypeName),
				cig_trace::details::SField_ulong<cigTraceFldDef_UInt>("TypeId", localMethod.m_typeId),
				cigTraceFld_text<cigTraceFldDef_Text>("TypeName", szLocalTypeName),
				cig_trace::details::SField_ulong<cigTraceFldDef_UInt>("Direction", static_cast<uint32_t>(remoteMethod.m_direction)),
				cig_trace::details::SField_ulong<cigTraceFldDef_UInt>("Direction", static_cast<uint32_t>(localMethod.m_direction)),
				cig_trace::details::SField_ulong<cigTraceFldDef_UInt>("TokenId", remoteMethod.m_tokenId),
				cig_trace::details::SField_ulong<cigTraceFldDef_UInt>("TokenId", localMethod.m_tokenId));
		},
		[&contentListOut]()
		{
			contentListOut.Add("...");
		});
}

SLayoutMismatch LayoutCompare(
	const CSerializedEntityLayout& remoteLayout,
	const CSerializedEntityLayout& localLayout,
	unsigned int localLayoutHash,
	INetworkComponentPtr_NoSpawnChecks pNetworkComponent)
{
	SLayoutMismatch result;
	result.m_signatureMismatch = false;
	result.m_tokenMismatchCount = 0;
	result.m_variableMismatchCount = 0;
	result.m_methodMismatchCount = 0;

	const SNetEntitySignature remoteSignature(remoteLayout);
	if (remoteSignature.m_serverLayoutHash != localLayoutHash)
	{
		result.m_contentList.Add(
			"! Signature [Remote=$$ Local=$$] MODIFIED",
			remoteSignature.m_serverLayoutHash,
			localLayoutHash);
		result.m_contentList.Add("******************************************");
	}

	const eastl::span<const CSerializedEntityLayout::SToken> remoteTokens(
		remoteLayout.GetTokens(),
		remoteLayout.GetTokensCount());
	const eastl::span<const CSerializedEntityLayout::SToken> localTokens(
		localLayout.GetTokens(),
		localLayout.GetTokensCount());
	CTokenMoveContext tokenMoveContext(remoteTokens, localTokens);

	result.m_tokenMismatchCount = CompareTokens(
		tokenMoveContext,
		remoteTokens,
		localTokens,
		pNetworkComponent,
		result.m_contentList);
	if (result.m_tokenMismatchCount != 0)
	{
		result.m_contentList.Add("******************************************");
	}

	const eastl::span<const CSerializedEntityLayout::SVariable> remoteVariables(
		remoteLayout.GetVariables(),
		remoteLayout.GetVariablesCount());
	const eastl::span<const CSerializedEntityLayout::SVariable> localVariables(
		localLayout.GetVariables(),
		localLayout.GetVariablesCount());

	result.m_variableMismatchCount = CompareVariables(
		tokenMoveContext,
		remoteVariables,
		localVariables,
		pNetworkComponent,
		result.m_contentList);
	if (result.m_variableMismatchCount != 0)
	{
		result.m_contentList.Add("******************************************");
	}

	const eastl::span<const CSerializedEntityLayout::SRemoteMethod> remoteMethods(
		remoteLayout.GetRemoteMethods(),
		remoteLayout.GetRemoteMethodsCount());
	const eastl::span<const CSerializedEntityLayout::SRemoteMethod> localMethods(
		localLayout.GetRemoteMethods(),
		localLayout.GetRemoteMethodsCount());

	result.m_methodMismatchCount = CompareRemoteMethods(
		tokenMoveContext,
		remoteMethods,
		localMethods,
		pNetworkComponent,
		result.m_contentList);
	if (result.m_methodMismatchCount != 0)
	{
		result.m_contentList.Add("******************************************");
	}

	return result;
}
