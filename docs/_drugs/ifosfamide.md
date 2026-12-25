---
layout: default
title: Ifosfamide
parent: Model Prediction Only (L5)
nav_order: 229
evidence_level: L5
indication_count: 10
last_modified_at: 2026-11-24
monitor_inn: "IFOSFAMIDE"
predicted_indications: ["female breast carcinoma", "unclassified myelodysplastic syndrome", "partial deletion of the long arm of chromosome 5", "refractory cytopenia of childhood", "severe congenital hypochromic anemia with ringed sideroblasts", "aregenerative anemia", "rhabdomyosarcoma (disease)", "myelodysplastic syndrome", "monocytic leukemia", "botryoid-type embryonal rhabdomyosarcoma of the vagina"]
description: "Ifosfamide: predicted new indication Female breast carcinoma (evidence level L5). In New Zealand: 4 Pharmac Schedule items"
---

# Ifosfamide
{: .fs-9 }

Evidence Level: **L5** | Predicted Indications: **10** 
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

## Ifosfamide: Female breast carcinoma
{: .text-alpha }

## One-Sentence Summary

Ifosfamide is an alkylating chemotherapy drug used in cancer treatment.
The TxGNN model predicts it may be effective for **female breast carcinoma**, with **6 clinical trials** (all Phase 1/2, mostly multi-agent regimens) and **20 publications** currently supporting this direction.
The strongest evidence in the model's top ten predictions is for **rhabdomyosarcoma (rank 7)**, which has several Phase 3 trials, although most of them are in soft tissue sarcoma generally.

<!-- review:begin nz-lic-20261106-ifosfamide-1 -->

> **Review correction (2026-11-06)**: Originally stated: "Ifosfamide is an alkylating chemotherapy drug used in cancer treatment. Its New Zealand licences are all cancelled, and the licence records compiled for this report contain no approved-indication text." Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-ifosfamide-1 -->

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Female breast carcinoma |
| TxGNN Prediction Score | 0.9991 |
| Evidence Level | L5 (as graded in the data compiled for this report; the breast trials are Phase 1/2, with no completed Phase 3 RCT) |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (4 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 4 |
| Recommended Decision | Hold (Research Question) for breast carcinoma; Proceed with Guardrails for rhabdomyosarcoma |

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for ifosfamide: "Ifosfamide is a prodrug that requires metabolic activation by hepatic cytochrome P450 isoenzymes to exert its cytotoxic activity. Activation occurs by hydroxylation at the ring carbon atom forming the unstable intermediate 4-hydroxyifosfamide and its ring-opened aldo tautomer, which decomposes to yield the cytotoxic and urotoxic compound acrolein and an alkylating isophosphoramide mustard." ([DailyMed: Ifex (ifosfamide) prescribing information, Baxter Healthcare Corporation](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=b7241707-7538-4d1a-91e7-3a25a91e0b9a), label version 2026-10-07; accessed 2026-11-19.) Ifosfamide is a well-known oxazaphosphorine alkylating agent and a prodrug. The liver activates it into metabolites that cross-link DNA, which kills rapidly dividing tumour cells. Mesna is routinely given alongside it to protect the bladder.

Breast carcinoma is a rapidly proliferating solid tumour, so a DNA-damaging agent is mechanistically plausible. Published reviews report single-agent response rates of roughly 7–30% in pretreated metastatic breast cancer, and higher rates in combination regimens. Ifosfamide-based regimens have also been used in metaplastic breast cancer and phyllodes tumours.

The supporting trials are mostly Phase 1/2 and use combination or high-dose regimens, so the contribution of ifosfamide alone is hard to isolate.

## Clinical Trial Evidence

Trials for female breast carcinoma (the top prediction):

| Trial Number | Phase | Status | Enrollment | Key Findings |
|---------|------|------|------|---------|
| [NCT00026078](https://clinicaltrials.gov/study/NCT00026078) | Phase 2 | Unknown | 42 | Docetaxel plus ifosfamide as first-line therapy in metastatic breast cancer; the most direct test of ifosfamide in this indication, with no randomized comparator |
| [NCT00012311](https://clinicaltrials.gov/study/NCT00012311) | Phase 2 | Unknown | Not reported | Multi-cycle high-dose versus optimized conventional chemotherapy in metastatic breast cancer; multi-agent, so the ifosfamide-specific effect is unclear |
| [NCT00002854](https://clinicaltrials.gov/study/NCT00002854) | Phase 1 | Completed | 33 | Sequential high-dose cisplatin, cyclophosphamide, etoposide and ifosfamide with stem cell support; safety and feasibility data |
| [NCT00006032](https://clinicaltrials.gov/study/NCT00006032) | Phase 2 | Terminated | Not reported | Intensive-dose topotecan, ifosfamide/mesna and etoposide with autologous stem cell rescue in metastatic breast cancer |
| [NCT00003086](https://clinicaltrials.gov/study/NCT00003086) | Phase 1/2 | Terminated | 12 | Samarium-153 within a double autologous transplant; ifosfamide is only a background component |
| [NCT00020722](https://clinicaltrials.gov/study/NCT00020722) | Phase 2 | Terminated | 7 | Activated T cells after stem cell transplant in stage IV breast cancer; ifosfamide is peripheral |

Selected Phase 3 trials supporting the rhabdomyosarcoma prediction (rank 7, score 0.9967):

| Trial Number | Phase | Status | Enrollment | Key Findings |
|---------|------|------|------|---------|
| [NCT00003212](https://clinicaltrials.gov/study/NCT00003212) | Phase 3 | Completed | 780 | Two ifosfamide schedules versus standard-dose doxorubicin in advanced soft tissue sarcoma |
| [NCT00061984](https://clinicaltrials.gov/study/NCT00061984) | Phase 3 | Completed | 455 | Doxorubicin alone versus doxorubicin plus ifosfamide as first-line therapy in advanced soft tissue sarcoma |
| [NCT00003052](https://clinicaltrials.gov/study/NCT00003052) | Phase 3 | Completed | 340 | Neoadjuvant etoposide, ifosfamide and doxorubicin with or without regional hyperthermia in high-risk soft tissue sarcoma |
| [NCT00002641](https://clinicaltrials.gov/study/NCT00002641) | Phase 3 | Completed | 350 | Adjuvant high-dose doxorubicin and ifosfamide with lenograstim in high-grade soft tissue sarcoma |
| [NCT00025363](https://clinicaltrials.gov/study/NCT00025363) | Phase 2 | Completed | 150 | Randomized window study of irinotecan schedules with chemotherapy in relapsed rhabdomyosarcoma |

<!-- review:begin nz-ct-20261224-ifosfamide-1 -->

## Registered Trials for the Predicted Indications

The table lists registered clinical trials that name ifosfamide and that were found for the predicted indications shown on this page. The entries are reproduced from the registry record (ClinicalTrials.gov); registration is not evidence that the drug works for the indication, and nothing in this table changes the evidence level or the recommendation on this page.

| Predicted indication | Trial | Phase | Status | Enrolment | Start | Completion |
|------|------|------|------|------|------|------|
| female breast carcinoma | [NCT00026078](https://clinicaltrials.gov/study/NCT00026078) | Phase 2 | Unknown | 42 | 2001-03 | – |
| female breast carcinoma | [NCT00006032](https://clinicaltrials.gov/study/NCT00006032) | Phase 2 | Terminated | N/A | 2000-03 | 2001-04 |
| female breast carcinoma | [NCT00002854](https://clinicaltrials.gov/study/NCT00002854) | Phase 1 | Completed | 33 | 1994-12 | 2015-08 |
| refractory cytopenia of childhood | [NCT00003597](https://clinicaltrials.gov/study/NCT00003597) | Phase 1 | Completed | 16 | 1998-11 | 2005-09 |
| rhabdomyosarcoma (disease) | [NCT00003212](https://clinicaltrials.gov/study/NCT00003212) | Phase 3 | Completed | 780 | 1998-01 | – |
| rhabdomyosarcoma (disease) | [NCT00061984](https://clinicaltrials.gov/study/NCT00061984) | Phase 3 | Completed | 455 | 2003-04 | 2012-07 |
| rhabdomyosarcoma (disease) | [NCT00002641](https://clinicaltrials.gov/study/NCT00002641) | Phase 3 | Completed | 350 | 1995-02 | 2012-06 |
| rhabdomyosarcoma (disease) | [NCT00003052](https://clinicaltrials.gov/study/NCT00003052) | Phase 3 | Completed | 340 | 1997-07 | 2010-06 |
| rhabdomyosarcoma (disease) | [NCT02180867](https://clinicaltrials.gov/study/NCT02180867) | Phase 2/3 | Completed | 140 | 2014-08-12 | 2026-03-31 |
| rhabdomyosarcoma (disease) | [NCT06277154](https://clinicaltrials.gov/study/NCT06277154) | Phase 2 | Recruiting | 148 | 2024-02-21 | 2027-02 |
| rhabdomyosarcoma (disease) | [NCT06239272](https://clinicaltrials.gov/study/NCT06239272) | Phase 1/2 | Recruiting | 139 | 2024-03-27 | 2037-06 |
| rhabdomyosarcoma (disease) | [NCT00003292](https://clinicaltrials.gov/study/NCT00003292) | Phase 2 | Terminated | 7 | 1998-07 | 2004-01 |

Source: trial registry records collected for this report (ClinicalTrials.gov); 12 records matched the predicted indications on this page. Checked 2026-12-24.

<!-- review:end nz-ct-20261224-ifosfamide-1 -->

## Literature Evidence

Publications for female breast carcinoma:

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [14586149](https://pubmed.ncbi.nlm.nih.gov/14586149/) | 2003 | Review | Oncology | Ifosfamide is active in breast cancer; single-agent response rates are 7–30% in pretreated patients and higher in combinations, and mesna reduces urotoxicity |
| [8918497](https://pubmed.ncbi.nlm.nih.gov/8918497/) | 1996 | Phase 2 trial | J Clin Oncol | Ifosfamide plus vinorelbine as first-line chemotherapy in metastatic breast cancer |
| [8445421](https://pubmed.ncbi.nlm.nih.gov/8445421/) | 1993 | Phase 2 trial | J Clin Oncol | Ifosfamide plus mitoxantrone as first-line chemotherapy in metastatic breast cancer |
| [11932893](https://pubmed.ncbi.nlm.nih.gov/11932893/) | 2002 | Phase 2 trial | Cancer | Paclitaxel (24-hour infusion) plus ifosfamide in anthracycline-resistant metastatic breast carcinoma |
| [17370037](https://pubmed.ncbi.nlm.nih.gov/17370037/) | 2007 | Phase 2 trial | Invest New Drugs | Docetaxel plus ifosfamide in HER2-non-overexpressing advanced breast cancer after anthracyclines |
| [39306877](https://pubmed.ncbi.nlm.nih.gov/39306877/) | 2024 | Cohort | Curr Probl Cancer | Experience with ifosfamide-based chemotherapy in metaplastic breast cancer |
| [9226029](https://pubmed.ncbi.nlm.nih.gov/9226029/) | 1997 | Clinical study | Tumori | Ifosfamide plus etoposide in previously treated advanced breast cancer |
| [1390313](https://pubmed.ncbi.nlm.nih.gov/1390313/) | 1992 | Review | Ann Oncol | Ifosfamide monotherapy in breast cancer shows about a 20% objective response; slight superiority over cyclophosphamide |
| [2112056](https://pubmed.ncbi.nlm.nih.gov/2112056/) | 1990 | Clinical study | Cancer Chemother Pharmacol | Ifosfamide/etoposide with mesna uroprotection in 44 patients with advanced breast cancer |
| [39074497](https://pubmed.ncbi.nlm.nih.gov/39074497/) | 2024 | Cohort | J Natl Compr Canc Netw | Adjuvant chemotherapy and long-term prognosis in malignant phyllodes tumours of the breast |

Most of this literature consists of older Phase 2 studies and reviews. No randomized comparison of ifosfamide in breast cancer was identified.

<!-- review:begin nz-lic-20261106-ifosfamide-2 -->

> **Review correction (2026-11-06)**: Originally stated: "All three licences are valid, so ifosfamide is currently marketed with valid New Zealand authorization." Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-ifosfamide-2 -->

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 712736 | Holoxan | Ifosfamide | Inj 1 g | Yes |
| 2204223 | Baxter | Ifosfamide | Inj 1 mg for ECP | Yes |
| 712760 | Holoxan | Ifosfamide | Inj 2 g | Yes |
| 2734753 | Ifomid - M | Ifosfamide with Mesna | Inj 2 g vial with mesna 3 x 100 mg per ml, 4 ml a… | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

<!-- review:begin nz-lsmpc-20261225-ifosfamide-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Holoxan, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> Holoxan is indicated in:
> Bronchogenic carcinoma (including SCLC and NSCLC)

Source: [Holoxan — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/h/Holoxaninj.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 712736; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-ifosfamide-1 -->

## Cytotoxicity

| Item | Content |
|------|------|
| Cytotoxicity Classification | Conventional cytotoxic (oxazaphosphorine alkylating agent) |
| Myelosuppression Risk | High; leukopenia, anaemia and thrombocytopenia are expected, especially in combination or high-dose regimens |
| Emetogenicity Classification | Moderate to high, depending on dose |
| Monitoring Items | CBC with differential, renal function and electrolytes (including potassium), liver function, urinalysis, and neurological status |
| Handling Protection | Must follow cytotoxic drug handling regulations |

Please refer to the package insert warnings and precautions for full details.

<!-- review:begin nz-pk-20261224-ifosfamide-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for ifosfamide. It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Distribution | "Ifosfamide volume of distribution (Vd) approximates the total body water volume, suggesting that distribution takes place with minimal tissue binding. Following intravenous administration of 1.5 g/m 2 over 0.5 hours once daily for 5 days to 15 patients with neoplastic disease, the median Vd of ifosfamide was 0.64 L/kg on Day 1 and 0.72 L/kg on Day 5." |
| Metabolism | "Ifosfamide is extensively metabolized in humans through two metabolic pathways: ring oxidation ('activation') to form the active metabolite, 4-hydroxy-ifosfamide and side-chain oxidation to form the inactive metabolites, 3-dechloro-ethylifosfamide or 2-dechloroethylifosfamide with liberation of the toxic metabolite, chloroacetaldehyde." |
| Excretion | "After administration of doses of 5 g/m 2 of 14 C-labeled ifosfamide, from 70% to 86% of the dosed radioactivity was recovered in urine as metabolites, with about 61% of the dose excreted as parent compound. At doses of 1.6 to 2.4 g/m 2 only 12% to 18% of the dose was excreted in the urine as unchanged drug within 72 hours." |

Source: [DailyMed: ifosfamide prescribing information, Meitheal Pharmaceutical Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=ee600728-df69-4e61-9c94-5ef3801b80ad), label version 2026-10-02; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-ifosfamide-1 -->

## Safety Considerations

- **Contraindication signals from the knowledge graph** (drug-disease links, not label text): kidney disease, pyoureter, liver disease, gallbladder disease, thrombocytopenia, potassium deficiency disease, anaemia, macrocytic anaemia, hyperbilirubinaemia, hereditary hyperbilirubinaemia, Gilbert syndrome, renal tubular acidosis, leukopenia, and Fanconi renotubular syndrome.
- **Drug interactions**: 100 interactions were identified, and the first 20 retrieved were mostly Moderate, with one Minor (levofloxacin). Notable examples:
  - nephrotoxic agents: amphotericin B (including lipid complex), kanamycin, neomycin
  - sulfonylureas and other antidiabetic agents: chlorpropamide, glimepiride, glipizide, glyburide, tolazamide, acetohexamide, nateglinide, repaglinide
  - antiemetics and CNS-active drugs: aprepitant, metoclopramide, dronabinol, nabilone, scopolamine, bupropion, morphine
- **Guardrails from the literature**: neurotoxicity, nephrotoxicity, haemorrhagic cystitis (mesna is required), myelosuppression and secondary malignancy, including therapy-related myelodysplastic syndrome and leukaemia.

Package insert warnings and contraindications were not available for this report, so please refer to the package insert for label-based safety information.

## Conclusion and Next Steps

**Decision: Hold (Research Question) for female breast carcinoma**

**Rationale:**
- The breast cancer evidence consists of Phase 1/2 trials and older Phase 2 literature, mostly of combination regimens. No completed Phase 3 trial tests ifosfamide in breast cancer, and ifosfamide's own contribution is hard to separate.
- Among the other predictions, **rhabdomyosarcoma** (rank 7) has the strongest support (L1, with multiple Phase 3 trials), and could be considered **Proceed with Guardrails**. However, the Phase 3 trials are largely in soft tissue sarcoma or in combination regimens. Ifosfamide is already established in rhabdomyosarcoma regimens, so this is more confirmation than new repurposing.
- Predictions for myelodysplastic syndromes, refractory cytopenia, aregenerative anaemia, sideroblastic anaemia, 5q deletion and monocytic leukaemia lack supporting evidence or conflict with the drug's myelosuppressive and secondary-malignancy profile, so they are **Hold**.
- The botryoid embryonal rhabdomyosarcoma of the vagina prediction (rank 10) is plausible by extension from rhabdomyosarcoma, but rests on one case report (Research Question).

**To proceed, the following is needed:**
- Package insert warnings and contraindications (Medsafe), which are currently missing and block safety screening
- Detailed mechanism of action data (DrugBank)
- Approved-indication text and the regulatory status of any replacement product in New Zealand
- For breast cancer: randomized or well-controlled comparative data isolating ifosfamide's contribution, particularly in metaplastic breast cancer and phyllodes tumours
- A safety monitoring plan covering neurotoxicity, nephrotoxicity, haemorrhagic cystitis and myelosuppression, and long-term follow-up for secondary malignancy

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-06 | Removed: "Its New Zealand licences are all cancelled, and the licence records compiled for this report contain no approved-indication text" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-06 | Removed: "All three licences are valid, so ifosfamide is currently marketed with valid New Zealand authorization" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-19 | "Detailed mechanism of action data is not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Ifex (ifosfamide) prescribing information, Baxter Healthcare Corporation](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=b7241707-7538-4d1a-91e7-3a25a91e0b9a) |
| 2026-12-24 | Pharmacokinetics section added (Distribution, Metabolism, Excretion), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: ifosfamide prescribing information, Meitheal Pharmaceutical Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=ee600728-df69-4e61-9c94-5ef3801b80ad) |
| 2026-12-24 | Registered trials for the predicted indications listed (12 records), quoted from the trial registry entries | Added a sourced section | [ClinicalTrials.gov](https://clinicaltrials.gov/) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Holoxan added as a quotation | Added a sourced section | [Holoxan — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/h/Holoxaninj.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

