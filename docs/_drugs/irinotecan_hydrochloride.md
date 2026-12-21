---
layout: default
title: Irinotecan Hydrochloride
parent: Model Prediction Only (L5)
nav_order: 284
evidence_level: L5
indication_count: 1
drugbank_id: DB00762
monitor_inn: "Irinotecan"
predicted_indications: ["female breast carcinoma"]
last_modified_at: 2026-12-22
description: "Irinotecan Hydrochloride: predicted new indication Female breast carcinoma (evidence level L5). In New Zealand: 5 Pharmac Schedule items"
---

# Irinotecan Hydrochloride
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

## Irinotecan Hydrochloride: Female breast carcinoma
{: .text-alpha }

## One-Sentence Summary

Irinotecan hydrochloride is a cytotoxic anticancer drug that acts as a topoisomerase I inhibitor and is marketed in New Zealand as injectable products.
The TxGNN model predicts it may be useful for **female breast carcinoma** (score 0.9908).
The evidence is early-stage: **9 registered clinical trials** and **20 publications** were compiled, and only a few studies address breast cancer directly. None of these is a randomised efficacy trial of irinotecan in breast cancer.

---

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Female breast carcinoma |
| TxGNN Prediction Score | 0.9908 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (5 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 5 |
| Number of Authorizations | 5 |
| Recommended Decision | Hold |

---

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for irinotecan hydrochloride: "Irinotecan is a derivative of camptothecin. Camptothecins interact specifically with the enzyme topoisomerase I, which relieves torsional strain in DNA by inducing reversible single-strand breaks. Irinotecan and its active metabolite SN-38 bind to the topoisomerase I-DNA complex and prevent religation of these single-strand breaks." ([DailyMed: Camptosar (irinotecan hydrochloride) prescribing information, Pharmacia & Upjohn Company LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=e518dfc6-7e93-4fee-a66c-51e1ab71c056), label version 2026-05-12; accessed 2026-12-21.) From general pharmacology, irinotecan is a prodrug converted to SN-38, a topoisomerase I inhibitor. SN-38 causes DNA damage in cells that are actively dividing, which is why irinotecan is classed as a cytotoxic anticancer agent. Breast cancer cells divide rapidly, so this mechanism could plausibly apply.

Two lines of literature give indirect support:

- **SN-38 as a payload in breast cancer.** Sacituzumab govitecan is an antibody-drug conjugate that carries SN-38 to Trop-2-expressing tumours. It has been studied extensively in breast cancer, including triple-negative disease. Because the antibody changes how much drug reaches the tumour and how toxic it is, these results cannot be applied directly to irinotecan.
- **Irinotecan itself in breast cancer.** A 2003 review described irinotecan as having only marginal single-agent activity in breast cancer. It discussed a rationale for sequential use with mitomycin based on preclinical synergy. A 1998 review noted early-phase activity across many tumour types, including breast cancer.

The prediction is therefore mechanistically reasonable, but the direct clinical evidence in breast cancer is thin.

---

## Clinical Trial Evidence

| Trial Number | Phase | Status | Enrollment | Key Findings |
|---------|------|------|------|---------|
| [NCT00083148](https://clinicaltrials.gov/study/NCT00083148) | Phase 1 | Completed | 12 | Irinotecan followed by capecitabine in advanced breast carcinoma. Directly relevant, but small and mainly a dose and safety study. |
| [NCT00031681](https://clinicaltrials.gov/study/NCT00031681) | Phase 1 | Completed | 41 | UCN-01 plus irinotecan in resistant solid tumours, with a triple-negative breast cancer part. Informs safety and combination rationale. |
| [NCT00004095](https://clinicaltrials.gov/study/NCT00004095) | Phase 1 | Completed | 38 | Irinotecan plus gemcitabine in solid tumours. Not breast-specific and not designed to show efficacy. |
| [NCT05453825](https://clinicaltrials.gov/study/NCT05453825) | Phase 2 | Unknown | 180 | Basket study of navicixizumab alone or with paclitaxel or irinotecan. Cohorts include colorectal, gastric, triple-negative breast and ovarian cancers. |
| [NCT02419495](https://clinicaltrials.gov/study/NCT02419495) | Phase 1 | Terminated | 221 | Selinexor combined with standard chemotherapy or immunotherapy in advanced cancers. The role of irinotecan and any breast cancer subset are unconfirmed. |
| [NCT03678883](https://clinicaltrials.gov/study/NCT03678883) | Phase 2 | Active, not recruiting | 350 | GSK-3β inhibitor 9-ING-41 alone or with chemotherapy in refractory cancers. Focus is the investigational agent. |
| [NCT06840886](https://clinicaltrials.gov/study/NCT06840886) | Phase 1 | Recruiting | 426 | First-in-human dose escalation and expansion study of PHST001 in advanced solid tumours. Any role for irinotecan is unclear. |
| [NCT06769425](https://clinicaltrials.gov/study/NCT06769425) | Phase 1 | Recruiting | 157 | Combination study of the PARP1 inhibitor HS-10502 in advanced solid tumours. Irinotecan and breast cancer involvement are unconfirmed. |
| [NCT05238831](https://clinicaltrials.gov/study/NCT05238831) | Early Phase 1 | Withdrawn | 0 | Adaptive precision-medicine feasibility study. Withdrawn with no participants, so it provides no evidence. |

---

## Literature Evidence

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [41371050](https://pubmed.ncbi.nlm.nih.gov/41371050/) | 2026 | Phase 2 study | Eur J Cancer | PHENOMENAL study of liposomal irinotecan in HER2-negative breast cancer with brain metastases. It is based on the rationale that the liposomal form crosses the blood-brain barrier. Results are not available in the data compiled. This is a different formulation. |
| [12800602](https://pubmed.ncbi.nlm.nih.gov/12800602/) | 2003 | Review | Oncology (Williston Park) | Rationale for mitomycin and irinotecan in advanced breast cancer. Both drugs have marginal single-agent activity, and preclinical work suggests synergy when given sequentially. |
| [9726101](https://pubmed.ncbi.nlm.nih.gov/9726101/) | 1998 | Review | Oncology (Williston Park) | Overview of irinotecan activity across many tumour types, including breast cancer, based on preclinical and early clinical work. |
| [32223649](https://pubmed.ncbi.nlm.nih.gov/32223649/) | 2020 | Phase 3 study design | Future Oncol | TROPiCS-02: sacituzumab govitecan (SN-38 conjugate) in HR+/HER2- metastatic breast cancer. Indirect evidence. |
| [25944802](https://pubmed.ncbi.nlm.nih.gov/25944802/) | 2015 | Phase 1 | Clin Cancer Res | First-in-human trial of sacituzumab govitecan in diverse metastatic solid tumours. Indirect evidence. |
| [28558150](https://pubmed.ncbi.nlm.nih.gov/28558150/) | 2017 | Clinical study | Cancer | Safety and pharmacokinetics of sacituzumab govitecan in advanced epithelial cancers. Indirect evidence. |
| [31398063](https://pubmed.ncbi.nlm.nih.gov/31398063/) | 2019 | Review | Expert Rev Anticancer Ther | Sacituzumab govitecan as targeted therapy for triple-negative breast cancer. Indirect evidence. |
| [39768216](https://pubmed.ncbi.nlm.nih.gov/39768216/) | 2024 | Review | Cells | Sacituzumab govitecan in refractory triple-negative breast cancer. Indirect evidence. |
| [41931218](https://pubmed.ncbi.nlm.nih.gov/41931218/) | 2026 | Review | Drugs | Pharmacological rationale for sequential use of two antibody-drug conjugates in breast cancer. Indirect evidence. |
| [26101915](https://pubmed.ncbi.nlm.nih.gov/26101915/) | 2015 | Preclinical/Review | Oncotarget | Trop-2 as a target for SN-38 antibody-drug conjugate therapy in solid cancers. Indirect evidence. |

---

## New Zealand Market Information

Indication text is not recorded in the local licence data.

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

---

## Cytotoxicity

Detailed toxicity data were not available in the data compiled for this report. The entries below reflect general knowledge of this drug class. Please refer to the package insert warnings and precautions for authoritative information.

| Item | Content |
|------|------|
| Cytotoxicity Classification | Conventional cytotoxic (topoisomerase I inhibitor) |
| Myelosuppression Risk | High (neutropenia is a recognised concern) |
| Emetogenicity Classification | Moderate |
| Monitoring Items | CBC with differential, liver function including bilirubin, renal function, electrolytes, and monitoring for severe diarrhoea |
| Handling Protection | Follow cytotoxic drug handling regulations |

---

## Safety Considerations

Please refer to the package insert for safety information.

---

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The mechanism is plausible, and a few small early-phase studies directly address breast cancer. However, none of them is a randomised efficacy trial. A review describes single-agent activity in breast cancer as marginal, and much of the supporting literature concerns sacituzumab govitecan, which cannot be extrapolated to irinotecan. Safety and mechanism data are also missing from the compiled data.

**To proceed, the following is needed:**
- Package insert warnings and contraindications from the Medsafe website
- Detailed mechanism of action data
- Results of the Phase 1 irinotecan/capecitabine breast cancer study (NCT00083148) and the Phase 2 liposomal irinotecan study (PMID 41371050), to see whether any efficacy signal exists
- A breast cancer-specific efficacy comparison with current standard therapies
- A safety and monitoring plan for myelosuppression and severe diarrhoea

<!-- review:begin log -->

## Review Log

Below is the review log for this page. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database; model predictions, evidence levels, and conclusions were not rewritten.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-12-21 | "Detailed mechanism-of-action data are not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Camptosar (irinotecan hydrochloride) prescribing information, Pharmacia & Upjohn Company LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=e518dfc6-7e93-4fee-a66c-51e1ab71c056) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

