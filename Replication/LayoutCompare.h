#pragma once

#include <CrySystem/Trace/ContentList.h>
#include <cstdint>

class CSerializedEntityLayout;
class INetworkComponentPtr_NoSpawnChecks;

struct SLayoutMismatch
{
	bool m_signatureMismatch = false;
	uint32_t m_tokenMismatchCount = 0;
	uint32_t m_variableMismatchCount = 0;
	uint32_t m_methodMismatchCount = 0;
	cigFld::ContentList m_contentList{ 10 };
};

SLayoutMismatch LayoutCompare(
	const CSerializedEntityLayout& remoteLayout,
	const CSerializedEntityLayout& localLayout,
	unsigned int localLayoutHash,
	INetworkComponentPtr_NoSpawnChecks pNetworkComponent);
