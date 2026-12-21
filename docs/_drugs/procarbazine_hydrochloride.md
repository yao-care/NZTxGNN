---
layout: default
title: Procarbazine Hydrochloride
parent: Model Prediction Only (L5)
nav_order: 453
evidence_level: L5
indication_count: 5
drugbank_id: DB01168
monitor_inn: "Procarbazine"
predicted_indications: ["follicular lymphoma", "neuroblastoma", "ganglioneuroblastoma (disease)", "retroperitoneal neoplasm", "vertebral anomalies and variable endocrine and T-cell dysfunction"]
last_modified_at: 2026-12-22
description: "Procarbazine Hydrochloride: predicted new indication Follicular lymphoma (evidence level L5). In New Zealand: 1 Pharmac Schedule item"
---

# Procarbazine Hydrochloride
{: .fs-9 }

Evidence Level: **L5** | Predicted Indications: **5** 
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

## Procarbazine Hydrochloride: Follicular lymphoma
{: .text-alpha }

## One-Sentence Summary

Procarbazine hydrochloride is an oral alkylating-type cytotoxic drug that has long been used in lymphoma combination regimens.
The TxGNN model predicts it may be effective for **follicular lymphoma**, with **2 related clinical trials** and **12 publications** compiled for this report, but none of them isolates procarbazine's own effect in this disease.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Follicular lymphoma |
| TxGNN Prediction Score | 0.9946 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (1 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 1 |
| Number of Authorizations | 1 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for procarbazine hydrochloride: "The precise mode of cytotoxic action of procarbazine has not been clearly defined. After metabolic activation, procarbazine may inhibit the transmethylation of methyl groups of methionine into transfer RNA (t-RNA). The unavailability of t-RNA prevents protein synthesis, and consequently prevents DNA and RNA synthesis." ([DailyMed: Matulane (procarbazine hydrochloride) prescribing information, Leadiant Biosciences, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=1aa75a3a-18c9-49e1-91a6-293d0b7da756), label version 2026-10-09; accessed 2026-12-21.) Based on known information, procarbazine is an alkylating-type cytotoxic agent whose DNA-damaging activity is plausibly relevant to lymphoid malignancies.

It has historically been part of lymphoma combination regimens such as MOPP, ProMACE-MOPP and the low-dose oral PEP-C regimen. A 2006 report describes two patients with relapsed or refractory follicular lymphoma who achieved complete and durable remissions with prolonged daily procarbazine. This is the closest item to a direct signal, but it is only two cases.

The high TxGNN score is consistent with this established role in lymphoma regimens. A score is a model output, not clinical evidence.

## Clinical Trial Evidence

| Trial Number | Phase | Status | Enrollment | Key Findings |
|---------|------|------|------|---------|
| [NCT00577993](https://clinicaltrials.gov/study/NCT00577993) | Phase 3 | Completed | 210 | Fludarabine, mitoxantrone and dexamethasone plus rituximab in stage IV indolent lymphoma, comparing concurrent versus sequential rituximab. Procarbazine is not evident in the title, so it does not directly support this drug |
| [NCT00003113](https://clinicaltrials.gov/study/NCT00003113) | Phase 2 | Terminated | 6 | Oral combination chemotherapy with G-CSF in elderly patients with intermediate- or high-grade non-Hodgkin's lymphoma. Terminated with 6 patients, so there are no interpretable efficacy or safety data |

## Literature Evidence

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [16690522](https://pubmed.ncbi.nlm.nih.gov/16690522/) | 2006 | Review (case report) | Leuk Lymphoma | Two patients with relapsed/refractory follicular lymphoma achieved complete, durable remission with prolonged daily procarbazine |
| [1702144](https://pubmed.ncbi.nlm.nih.gov/1702144/) | 1991 | RCT | J Clin Oncol | 193 patients with advanced aggressive lymphoma, including follicular large-cell: ProMACE-CytaBOM was superior to ProMACE-MOPP |
| [22507790](https://pubmed.ncbi.nlm.nih.gov/22507790/) | 2012 | Cohort | Hematology | PEP-C low-dose oral metronomic regimen for refractory/relapsed lymphoma |
| [6370065](https://pubmed.ncbi.nlm.nih.gov/6370065/) | 1984 | Cohort | Ann Intern Med | 79 patients with nodular mixed lymphoma; high complete response rate and long remissions with various primary regimens |
| [8426197](https://pubmed.ncbi.nlm.nih.gov/8426197/) | 1993 | Cohort | J Clin Oncol | Clinical features and prognosis of follicular large-cell lymphoma |
| [2788716](https://pubmed.ncbi.nlm.nih.gov/2788716/) | 1989 | Cohort | J Clin Oncol | Eight-drug combination chemotherapy followed by involved-field radiotherapy in localized aggressive lymphomas, including follicular large-cell |
| [16230674](https://pubmed.ncbi.nlm.nih.gov/16230674/) | 2005 | Review | J Clin Oncol | New treatment options have changed survival in follicular lymphoma |
| [6366124](https://pubmed.ncbi.nlm.nih.gov/6366124/) | 1983 | Review | J Clin Oncol | Histologic conversion in non-Hodgkin's lymphomas after various treatments |
| [12017536](https://pubmed.ncbi.nlm.nih.gov/12017536/) | 2002 | Review | Oncology (Williston Park) | Role of mitoxantrone in non-Hodgkin's lymphoma |
| [11672513](https://pubmed.ncbi.nlm.nih.gov/11672513/) | 2001 | Not classified | J Hematother Stem Cell Res | Chemotherapy plus interferon-alpha2b versus chemotherapy in follicular lymphoma |

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 336548 | Natulan | Procarbazine hydrochloride | Cap 50 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

## Cytotoxicity

| Item | Content |
|------|------|
| Cytotoxicity Classification | Conventional cytotoxic (alkylating-type agent) |
| Myelosuppression Risk | Please refer to the package insert warnings and precautions |
| Emetogenicity Classification | Please refer to the package insert warnings and precautions |
| Monitoring Items | Haematological parameters (CBC with differential), liver and renal function |
| Handling Protection | Follow cytotoxic drug handling regulations |

## Safety Considerations

Please refer to the package insert for safety information. Package insert warnings and contraindications were not available in the data compiled for this report, and no drug interaction records were found.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
No study cited here directly tests procarbazine on its own in follicular lymphoma. The evidence is a model prediction, a two-patient report, and historical combination regimens in which procarbazine's contribution cannot be separated, so the evidence level is L5. The only registered trials are one with a different regimen and one terminated after 6 patients.

**To proceed, the following is needed:**
- Review of the full arms of the registered trials to confirm whether procarbazine is part of any regimen
- Studies that isolate procarbazine's contribution in follicular lymphoma, set against modern standard therapy
- Mechanism of action data
- Medsafe package insert warnings and contraindications for the safety screen

<!-- review:begin log -->

## Review Log

Below is the review log for this page. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database; model predictions, evidence levels, and conclusions were not rewritten.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-12-21 | "Detailed mechanism-of-action data is not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Matulane (procarbazine hydrochloride) prescribing information, Leadiant Biosciences, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=1aa75a3a-18c9-49e1-91a6-293d0b7da756) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

