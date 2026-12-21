---
layout: default
title: Epirubicin Hydrochloride
parent: Model Prediction Only (L5)
nav_order: 206
evidence_level: L5
indication_count: 7
drugbank_id: DB00445
monitor_inn: "Epirubicin"
predicted_indications: ["primary pulmonary lymphoma", "well-differentiated fetal adenocarcinoma of the lung", "small cell lung carcinoma", "pulmonary blastoma", "lung mixed small cell and squamous cell carcinoma", "myeloid leukemia", "upper aerodigestive tract neoplasm"]
last_modified_at: 2026-12-22
description: "Epirubicin Hydrochloride: predicted new indication Primary pulmonary lymphoma (evidence level L5). In New Zealand: 3 Pharmac Schedule items"
---

# Epirubicin Hydrochloride
{: .fs-9 }

Evidence Level: **L5** | Predicted Indications: **7** 
{: .fs-6 .fw-300 }

---

## Table of Contents
{: .no_toc .text-delta }

1. TOC
{:toc}

---

<div id="pharmacist" markdown="1">

## Pharmacist Assessment Report

</div>

## Epirubicin Hydrochloride: Primary pulmonary lymphoma
{: .text-alpha }

## One-Sentence Summary

Epirubicin hydrochloride is an anthracycline chemotherapy drug that is currently marketed in New Zealand.
The TxGNN model predicts it may be useful for **primary pulmonary lymphoma**, with a score of 0.9971.
No clinical trials are registered for this disease, and the 6 publications compiled for this report include only case reports, a retrospective analysis and general reviews, so the direct evidence is very limited.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Primary pulmonary lymphoma |
| TxGNN Prediction Score | 0.9971 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (3 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 3 |
| Number of Authorizations | 3 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for epirubicin hydrochloride: "Epirubicin is an anthracycline cytotoxic agent. Although it is known that anthracyclines can interfere with a number of biochemical and biological functions within eukaryotic cells, the precise mechanisms of epirubicin's cytotoxic and/or antiproliferative properties have not been completely elucidated." ([DailyMed: Ellence (epirubicin hydrochloride) prescribing information, Pharmacia & Upjohn Company LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=0a03c798-a652-4895-b29c-3b521a89ba42), label version 2026-07-24; accessed 2026-12-21.) Epirubicin is known from the literature to be an anthracycline, a 4' epimer of doxorubicin, used alone or with other cytotoxic agents across a range of malignancies. Anthracyclines are generally understood to act as topoisomerase II poisons, which is a reasonable pharmacological basis for activity in lymphoid cancers.

Doxorubicin-type anthracyclines are a backbone of standard lymphoma regimens such as CHOP-based therapy. This makes it plausible for a related anthracycline to be considered in a primary lung lymphoma. However, none of the cited publications tests epirubicin in primary pulmonary lymphoma. One older case report describes a primary non-Hodgkin lymphoma of the lung, but the abstract excerpt does not show epirubicin as the treatment. The remaining items concern other lymphomas (pleural MALT lymphoma, Hodgkin disease, extranodal DLBCL, DLBCL treated with Pola-R-CHP) or are general epirubicin reviews. This prediction is therefore best seen as a model-generated hypothesis, not a finding supported by direct studies.

## Clinical Trial Evidence

Currently no related clinical trials registered for primary pulmonary lymphoma.

## Literature Evidence

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [7686469](https://pubmed.ncbi.nlm.nih.gov/7686469/) | 1993 | Review | Drugs | Review of epirubicin pharmacology and use in cancer chemotherapy; efficacy comparable to doxorubicin in several solid tumours. Does not address lung lymphoma. |
| [1866500](https://pubmed.ncbi.nlm.nih.gov/1866500/) | 1991 | Case report | Rev Invest Clin | Single case of primary non-Hodgkin lymphoma of the lung with pleural effusion; the abstract excerpt does not show which drug was used. |
| [36237246](https://pubmed.ncbi.nlm.nih.gov/36237246/) | 2022 | Case report | Transl Cancer Res | Misdiagnosed primary MALT lymphoma of the pleura; diagnostic focus, no epirubicin data. |
| [10526668](https://pubmed.ncbi.nlm.nih.gov/10526668/) | 1999 | Pilot study | Cancer J Sci Am | VEBEP regimen plus involved-field radiotherapy in advanced Hodgkin disease; a different lymphoma. |
| [39192408](https://pubmed.ncbi.nlm.nih.gov/39192408/) | 2024 | Retrospective analysis | Zhongguo Shi Yan Xue Ye Xue Za Zhi | Single-centre analysis of primary extranodal DLBCL in the rituximab era; not specific to the lung. |
| [40728626](https://pubmed.ncbi.nlm.nih.gov/40728626/) | 2025 | Retrospective study | Ann Hematol | Pola-R-CHP in 117 first-line DLBCL patients, including trial-ineligible and low-IPI groups; not epirubicin-specific. |

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2204177 | Baxter | Epirubicin hydrochloride | Inj 1 mg for ECP | Yes |
| 2224143 | Epirubicin Ebewe | Epirubicin hydrochloride | Inj 2 mg per ml, 100 ml vial | Yes |
| 2224127 | Epirubicin Ebewe | Epirubicin hydrochloride | Inj 2 mg per ml, 25 ml vial | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

## Cytotoxicity

| Item | Content |
|------|------|
| Cytotoxicity Classification | Conventional cytotoxic (anthracycline class) |
| Myelosuppression Risk | High; anthracyclines commonly cause neutropenia. Please refer to the package insert for details |
| Emetogenicity Classification | Moderate to high, according to drug class |
| Monitoring Items | Complete blood count, liver and renal function, cardiac function (anthracycline cardiotoxicity is described in the literature compiled for this report) |
| Handling Protection | Must follow cytotoxic drug handling regulations |

## Safety Considerations

- **Secondary malignancy:** The literature compiled for this report describes acute myeloid leukaemia and myelodysplastic syndrome after adjuvant epirubicin, with risk related to epirubicin and cyclophosphamide doses.
- **Cardiotoxicity:** Anthracyclines carry a dose-dependent risk of cardiotoxicity, as described in the cited reviews.

Please refer to the package insert for full warnings, contraindications and drug interactions.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The model score is high (0.9971), but no clinical trial and no cited publication directly studies epirubicin in primary pulmonary lymphoma, so the evidence level is L5. Epirubicin is not part of the standard regimens described in the lymphoma papers compiled here.

**To proceed, the following is needed:**
- Direct clinical or observational evidence of epirubicin in primary pulmonary lymphoma, including comparison with standard doxorubicin-based regimens
- Mechanism-of-action data
- Package insert warnings and contraindications from Medsafe, which are currently missing, followed by a safety screen
- Approved indication text for the New Zealand licences

<!-- review:begin log -->

## Review Log

Below is the review log for this page. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database; model predictions, evidence levels, and conclusions were not rewritten.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-12-21 | "Detailed mechanism-of-action data is not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Ellence (epirubicin hydrochloride) prescribing information, Pharmacia & Upjohn Company LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=0a03c798-a652-4895-b29c-3b521a89ba42) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

