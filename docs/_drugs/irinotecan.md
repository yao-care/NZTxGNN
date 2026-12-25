---
layout: default
title: Irinotecan
parent: Model Prediction Only (L5)
nav_order: 242
drugbank_id: DB00762
evidence_level: L5
indication_count: 1
last_modified_at: 2026-11-24
monitor_inn: "Irinotecan"
predicted_indications: ["female breast carcinoma"]
description: "Irinotecan: predicted new indication Female breast carcinoma (evidence level L5). In New Zealand: 5 Pharmac Schedule items"
---

# Irinotecan
{: .fs-9 }

Evidence Level: **L5** | Predicted Indications: **1** 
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

## Irinotecan: Female breast carcinoma
{: .text-alpha }

## One-Sentence Summary

Irinotecan is a topoisomerase I inhibitor chemotherapy, originally used for metastatic colon cancer and pancreatic adenocarcinoma.
The TxGNN model predicts it may be effective for **female breast carcinoma**, but the supporting evidence is mostly early-phase: **9 clinical trials** (only 2 directly relevant, both Phase 1) and **20 publications**, none showing Phase 3 results for irinotecan itself in breast cancer.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Female breast carcinoma |
| TxGNN Prediction Score | 0.9908 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (5 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 5 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for irinotecan: "Irinotecan is a derivative of camptothecin. Camptothecins interact specifically with the enzyme topoisomerase I, which relieves torsional strain in DNA by inducing reversible single-strand breaks. Irinotecan and its active metabolite SN-38 bind to the topoisomerase I-DNA complex and prevent religation of these single-strand breaks." ([DailyMed: Camptosar (irinotecan hydrochloride) prescribing information, Pharmacia & Upjohn Company LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=e518dfc6-7e93-4fee-a66c-51e1ab71c056), label version 2026-05-12; accessed 2026-11-19.) Based on known pharmacology, irinotecan targets DNA topoisomerase I, and its active metabolite SN-38 causes DNA damage in rapidly dividing cells. This mechanism is not specific to one tumour type. The target mapping rests on structural similarity to camptothecin and topotecan rather than direct affinity data.

The strongest mechanistic support comes from sacituzumab govitecan, an anti-Trop-2 antibody-drug conjugate that delivers SN-38. It has been studied in metastatic breast cancer, including the Phase III TROPiCS-02 trial in HR+/HER2- disease. This supports the activity of the SN-38 payload in breast cancer but does not directly validate irinotecan itself.

Earlier literature describes irinotecan as having only marginal activity in breast cancer, with a rationale for sequential use with mitomycin, which upregulates topoisomerase I. The TxGNN score is a computational prediction, not clinical evidence.

<!-- review:begin nz-lic-20261106-irinotecan-1 -->

> **Review correction (2026-11-06)**: Originally stated: "All five authorizations are valid, and no approved indication text is available." Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-irinotecan-1 -->

## Clinical Trial Evidence

| Trial Number | Phase | Status | Enrollment | Key Findings |
|---------|------|------|------|---------|
| [NCT00083148](https://clinicaltrials.gov/study/NCT00083148) | Phase 1 | Completed | 12 | Irinotecan followed by capecitabine in advanced breast carcinoma; directly relevant but small, giving limited safety and feasibility evidence |
| [NCT00004095](https://clinicaltrials.gov/study/NCT00004095) | Phase 1 | Completed | 38 | Irinotecan plus gemcitabine in unresectable or metastatic solid tumours; not breast-specific |
| [NCT00031681](https://clinicaltrials.gov/study/NCT00031681) | Phase 1 | Completed | 41 | UCN-01 plus irinotecan in resistant solid tumours, with a triple-negative breast cancer part |
| [NCT05453825](https://clinicaltrials.gov/study/NCT05453825) | Phase 2 | Unknown | 180 | Navicixizumab alone or with paclitaxel or irinotecan in advanced solid tumours, including a triple-negative breast cancer cohort |
| [NCT03678883](https://clinicaltrials.gov/study/NCT03678883) | Phase 2 | Active, not recruiting | 350 | 9-ING-41 (GSK-3β inhibitor) with chemotherapy in refractory cancers; irinotecan's role is unclear |
| [NCT02419495](https://clinicaltrials.gov/study/NCT02419495) | Phase 1 | Terminated | 221 | Selinexor with several standard chemotherapies; focus is selinexor safety |
| [NCT06840886](https://clinicaltrials.gov/study/NCT06840886) | Phase 1 | Recruiting | 426 | First-in-human study of PHST001 in advanced solid tumours; indirect relevance |
| [NCT06769425](https://clinicaltrials.gov/study/NCT06769425) | Phase 1 | Recruiting | 157 | PARP1 inhibitor HS-10502 combinations in advanced solid tumours; indirect relevance |
| [NCT05238831](https://clinicaltrials.gov/study/NCT05238831) | Early Phase 1 | Withdrawn | 0 | Precision-medicine adaptive pilot study; no participants, no usable evidence |

<!-- review:begin nz-ct-20261224-irinotecan-1 -->

## Registered Trials for the Predicted Indications

The table lists registered clinical trials that name irinotecan and that were found for the predicted indications shown on this page. The entries are reproduced from the registry record (ClinicalTrials.gov); registration is not evidence that the drug works for the indication, and nothing in this table changes the evidence level or the recommendation on this page.

| Predicted indication | Trial | Phase | Status | Enrolment | Start | Completion |
|------|------|------|------|------|------|------|
| female breast carcinoma | [NCT05453825](https://clinicaltrials.gov/study/NCT05453825) | Phase 2 | Unknown | 180 | 2022-08-05 | 2024-12-15 |
| female breast carcinoma | [NCT00031681](https://clinicaltrials.gov/study/NCT00031681) | Phase 1 | Completed | 41 | 2001-12 | – |
| female breast carcinoma | [NCT00004095](https://clinicaltrials.gov/study/NCT00004095) | Phase 1 | Completed | 38 | 1999-08 | 2008-10 |
| female breast carcinoma | [NCT00083148](https://clinicaltrials.gov/study/NCT00083148) | Phase 1 | Completed | 12 | 2002-11 | 2006-09 |

Source: trial registry records collected for this report (ClinicalTrials.gov); 4 records matched the predicted indications on this page. Checked 2026-12-24.

<!-- review:end nz-ct-20261224-irinotecan-1 -->

## Literature Evidence

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [41371050](https://pubmed.ncbi.nlm.nih.gov/41371050/) | 2026 | Phase 2 study | Eur J Cancer | PHENOMENAL: liposomal irinotecan in HER2-negative breast cancer with brain metastases |
| [40877204](https://pubmed.ncbi.nlm.nih.gov/40877204/) | 2025 | Clinical study | Cancer Rep | Etirinotecan pegol (PEGylated irinotecan-type agent) in active brain metastases from lung or breast cancer |
| [32223649](https://pubmed.ncbi.nlm.nih.gov/32223649/) | 2020 | Trial design | Future Oncol | TROPiCS-02: Phase III design of sacituzumab govitecan (SN-38 conjugate) in HR+/HER2- metastatic breast cancer |
| [12800602](https://pubmed.ncbi.nlm.nih.gov/12800602/) | 2003 | Review | Oncology (Williston Park) | Rationale for mitomycin and irinotecan in advanced breast cancer; marginal single-agent activity, preclinical synergy |
| [9726101](https://pubmed.ncbi.nlm.nih.gov/9726101/) | 1998 | Review | Oncology (Williston Park) | Irinotecan activity across several tumours, including breast cancer |
| [25944802](https://pubmed.ncbi.nlm.nih.gov/25944802/) | 2015 | Phase 1 | Clin Cancer Res | First-in-human trial of sacituzumab govitecan in diverse metastatic solid tumours |
| [28558150](https://pubmed.ncbi.nlm.nih.gov/28558150/) | 2017 | Safety/PK report | Cancer | Safety and pharmacokinetics of sacituzumab govitecan in epithelial cancers |
| [40749148](https://pubmed.ncbi.nlm.nih.gov/40749148/) | 2025 | Early-phase study | J Clin Oncol | DEP-SN38 nanoparticle conjugate in advanced solid tumours: safety and preliminary efficacy |
| [26101915](https://pubmed.ncbi.nlm.nih.gov/26101915/) | 2015 | Preclinical | Oncotarget | Trop-2 as a target for the SN-38 conjugate sacituzumab govitecan |
| [19059062](https://pubmed.ncbi.nlm.nih.gov/19059062/) | 2008 | Review | Clin Lab Med | Pharmacogenomics of irinotecan and tamoxifen (UGT1A1-related toxicity) |

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2204142 | Baxter | Irinotecan hydrochloride | Inj 1 mg for ECP | Yes |
| 2711036 | Accord | Irinotecan hydrochloride | Inj 20 mg per ml, 25 ml vial | Yes |
| 2351013 | Irinotecan-Rex | Irinotecan hydrochloride | Inj 20 mg per ml, 5 ml vial | Yes |
| 2401916 | Irinotecan Actavis 100 | Irinotecan hydrochloride | Inj 20 mg per ml, 5 ml vial | Yes |
| 2621177 | Accord | Irinotecan hydrochloride | Inj 20 mg per ml, 5 ml vial | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

<!-- review:begin nz-lsmpc-20261225-irinotecan-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Irinotecan Actavis 100, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> Irinotecan Actavis is indicated as a component of first line therapy for patients with metastatic carcinoma of the colon or rectum. Irinotecan Actavis is also indicated for patients with metastatic carcinoma of the colon or rectum whose disease has recurred or progressed following initial therapy.

Source: [Irinotecan Actavis 100 — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/i/irinotecanactavisinj.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 2401916; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-irinotecan-1 -->

## Cytotoxicity

| Item | Content |
|------|------|
| Cytotoxicity Classification | Conventional cytotoxic (topoisomerase I inhibitor) |
| Myelosuppression Risk | High (the knowledge graph lists neutropenia, thrombocytopenia, agranulocytosis and anaemia as contraindication-related conditions) |
| Emetogenicity Classification | Please refer to the package insert warnings and precautions |
| Monitoring Items | CBC with differential, liver function (including bilirubin), renal function; consider UGT1A1 genotyping given the pharmacogenomic literature |
| Handling Protection | Must follow cytotoxic drug handling regulations |

<!-- review:begin nz-pk-20261224-irinotecan-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for irinotecan (listed in the United States as irinotecan hydrochloride). It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Metabolism | "Irinotecan is subject to extensive metabolic conversion by various enzyme systems, including esterases to form the active metabolite SN-38, and UGT1A1 mediating glucuronidation of SN-38 to form the inactive glucuronide metabolite SN-38G. Irinotecan can also undergo CYP3A4-mediated oxidative metabolism to several inactive oxidation products, one of which can be hydrolyzed by carboxylesterase to release SN-38." |
| Excretion | "The disposition of irinotecan has not been fully elucidated in humans. The urinary excretion of irinotecan is 11% to 20%; SN-38, &lt;1%; and SN-38 glucuronide, 3%." |

Source: [DailyMed: irinotecan hydrochloride prescribing information, Qilu Pharmaceutical Co., Ltd.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=afcdde49-ec0c-4c56-a1af-2917185b1a08), label version 2021-03-10; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-irinotecan-1 -->

## Safety Considerations

- **Contraindication-related conditions (knowledge graph, not label text)**: kidney disease, pyoureter, pancreatitis, liver disease, gallbladder disease, thrombocytopenia, neutropenia, agranulocytosis, anaemia (including macrocytic anaemia), ileus, intestinal obstruction, hyperbilirubinaemia (including hereditary forms and Gilbert syndrome), interstitial lung disease and diarrhoeal disease.
- **Drug Interactions**: The interaction query returned one pharmacology entry, the target DNA topoisomerase I, and no interacting-drug data with severity levels.

Package insert warnings and contraindications could not be retrieved, so please refer to the package insert for the full safety information.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The evidence consists of small Phase 1 studies and indirect data from SN-38 antibody-drug conjugates, with no Phase 3 results for irinotecan in breast cancer. Irinotecan has also been described as having only marginal activity in this disease. At this stage it is a research question rather than an actionable repurposing candidate.

<!-- review:begin nz-lic-20261106-irinotecan-2 -->

> **Review correction (2026-11-06)**: Originally stated: "Irinotecan has also been described as having only marginal activity in this disease. The drug is marketed in New Zealand, with all 5 licences valid, but package insert safety data are missing." Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-irinotecan-2 -->

**To proceed, the following is needed:**
- Medsafe package insert warnings and contraindications (blocking gap for safety screening)
- Mechanism of action data from DrugBank
- Results of the PHENOMENAL Phase 2 study and any randomised data on irinotecan or liposomal irinotecan in breast cancer

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-06 | Removed: "All five authorizations are valid, and no approved indication text is available" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-06 | Removed: "The drug is marketed in New Zealand, with all 5 licences valid, but package insert safety data are missing" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-19 | "Detailed mechanism of action data is not available in the compiled data" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Camptosar (irinotecan hydrochloride) prescribing information, Pharmacia & Upjohn Company LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=e518dfc6-7e93-4fee-a66c-51e1ab71c056) |
| 2026-12-24 | Pharmacokinetics section added (Metabolism, Excretion), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: irinotecan hydrochloride prescribing information, Qilu Pharmaceutical Co., Ltd.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=afcdde49-ec0c-4c56-a1af-2917185b1a08) |
| 2026-12-24 | Registered trials for the predicted indications listed (4 records), quoted from the trial registry entries | Added a sourced section | [ClinicalTrials.gov](https://clinicaltrials.gov/) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Irinotecan Actavis 100 added as a quotation | Added a sourced section | [Irinotecan Actavis 100 — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/i/irinotecanactavisinj.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

