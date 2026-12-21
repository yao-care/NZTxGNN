---
layout: default
title: Tamoxifen Citrate
parent: Model Prediction Only (L5)
nav_order: 512
evidence_level: L5
indication_count: 3
drugbank_id: DB00675
monitor_inn: "Tamoxifen"
predicted_indications: ["mammary Paget disease", "Ehrlich tumor carcinoma", "botryoid-type embryonal rhabdomyosarcoma of the vagina"]
last_modified_at: 2026-12-22
description: "Tamoxifen Citrate: predicted new indication Mammary Paget disease (evidence level L5). In New Zealand: 2 Pharmac Schedule items"
---

# Tamoxifen Citrate
{: .fs-9 }

Evidence Level: **L5** | Predicted Indications: **3** 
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

## Tamoxifen Citrate: Mammary Paget disease
{: .text-alpha }

## One-Sentence Summary

Tamoxifen citrate is an estrogen receptor modulator that is marketed in New Zealand as 10 mg and 20 mg tablets.
The TxGNN model predicts it may be useful for **mammary Paget disease**, with a score of **0.9969**.
The supporting evidence is thin and indirect: **1 clinical trial** that only touches the topic (a tamoxifen side-effect study) and **10 publications**, mostly case reports and surgical or recurrence series.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Mammary Paget disease |
| TxGNN Prediction Score | 0.9969 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (2 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 2 |
| Number of Authorizations | 2 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for tamoxifen citrate: "Tamoxifen is an estrogen agonist/antagonist. Tamoxifen competes with estrogen for binding to the estrogen receptor, which can result in a decrease in estrogen receptor signaling-dependent growth in breast tissue. Tamoxifen has demonstrated antitumor activity against human breast cancer cell lines xenografted in mice." ([DailyMed: Soltamox (tamoxifen citrate) prescribing information, Mayne Pharma](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=1e6ff055-590c-41e6-9530-1fdf04cdbd02), label version 2021-11-29; accessed 2026-12-21.) Tamoxifen is an estrogen receptor modulator, a class that blocks estrogen-driven growth signals in hormone-sensitive tumours.

Mammary Paget disease (Paget disease of the nipple) is frequently associated with underlying ductal carcinoma in situ or invasive breast cancer. If the underlying tumour is hormone receptor-positive, endocrine therapy is biologically plausible. Two case reports describe tamoxifen use in this setting:
- One extensive case of Paget disease of the nipple responded to tamoxifen, though it was also treated with radiation therapy.
- A series of 48 patients included a single patient treated with tamoxifen.

The evidence is still indirect. No trial has tested tamoxifen for mammary Paget disease itself, and the literature consists mainly of case reports and surgical or recurrence series. The model score alone does not establish efficacy.

## Clinical Trial Evidence

| Trial Number | Phase | Status | Enrollment | Key Findings |
|---------|------|------|------|---------|
| [NCT00002920](https://clinicaltrials.gov/study/NCT00002920) | Phase 3 | Completed | 313 | Medroxyprogesterone acetate vs observation to prevent endometrial disorders in postmenopausal women taking tamoxifen. This is a tamoxifen side-effect study, not a test of efficacy in mammary Paget disease. It offers tangential safety context only. |

## Literature Evidence

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [14965622](https://pubmed.ncbi.nlm.nih.gov/14965622/) | 2001 | Case report | Breast | Unusually extensive Paget disease of the nipple. A response was achieved with tamoxifen, and radiation therapy was also used. |
| [1648987](https://pubmed.ncbi.nlm.nih.gov/1648987/) | 1991 | Review (case series) | Br J Surg | 48 women with Paget disease of the nipple. Most had in situ or invasive ductal carcinoma, and only one was treated with tamoxifen. |
| [25759627](https://pubmed.ncbi.nlm.nih.gov/25759627/) | 2014 | Meta-analysis | Breast Care (Basel) | Local recurrence after mastectomy versus breast-conserving surgery for Paget disease. Total recurrence rate was reported as high as 20-40%. |
| [16277886](https://pubmed.ncbi.nlm.nih.gov/16277886/) | 2005 | Cohort | Clin Breast Cancer | Paget disease of the nipple as local recurrence after breast-conservation treatment in 2181 women. |
| [17319355](https://pubmed.ncbi.nlm.nih.gov/17319355/) | 2006 | Cohort | Niger J Clin Pract | 8 of 240 breast cancer patients in Benin City had Paget disease of the nipple-areola complex. |
| [19112575](https://pubmed.ncbi.nlm.nih.gov/19112575/) | 2009 | Cohort / case | Arch Gynecol Obstet | Vulvar and breast Paget disease with synchronous underlying cancer. |
| [8955252](https://pubmed.ncbi.nlm.nih.gov/8955252/) | 1996 | Case report | Am Surg | Paget disease of the male breast, with a review of 32 cases in the literature. |
| [12924421](https://pubmed.ncbi.nlm.nih.gov/12924421/) | 2003 | Case report | Surg Today | Synchronous bilateral breast cancer with Paget disease and invasive ductal carcinoma. |
| [34463889](https://pubmed.ncbi.nlm.nih.gov/34463889/) | 2022 | Case report | Invest New Drugs | Successful tamoxifen treatment of hormone receptor-positive metastatic extramammary Paget disease. This is a related but different disease. |
| [18288984](https://pubmed.ncbi.nlm.nih.gov/18288984/) | 2008 | Review | Curr Med Chem | Review of therapies for bone loss-associated diseases. Only tangentially related. |

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2556944 | Tamoxifen Sandoz | Tamoxifen citrate | Tab 10 mg | Yes |
| 2556952 | Tamoxifen Sandoz | Tamoxifen citrate | Tab 20 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

## Cytotoxicity

| Item | Content |
|------|------|
| Cytotoxicity Classification | Endocrine therapy (estrogen receptor modulator), not a conventional cytotoxic agent |
| Myelosuppression Risk | Please refer to the package insert warnings and precautions |
| Emetogenicity Classification | Please refer to the package insert warnings and precautions |
| Monitoring Items | Please refer to the package insert warnings and precautions |
| Handling Protection | Please refer to the package insert warnings and precautions |

## Safety Considerations

Please refer to the package insert for safety information.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The model score is high, but no trial has tested tamoxifen in mammary Paget disease. The direct evidence is limited to isolated case reports, and the single listed trial concerns a tamoxifen side effect. The evidence level is L4.

**To proceed, the following is needed:**
- Hormone receptor status data for Paget disease patients, to identify who could plausibly benefit from endocrine therapy
- Prospective or well-designed observational studies of tamoxifen in mammary Paget disease
- Mechanism of action data
- Package insert warnings and contraindications from Medsafe, to enable safety screening

<!-- review:begin log -->

## Review Log

Below is the review log for this page. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database; model predictions, evidence levels, and conclusions were not rewritten.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-12-21 | "Currently, detailed mechanism of action data is not available" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Soltamox (tamoxifen citrate) prescribing information, Mayne Pharma](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=1e6ff055-590c-41e6-9530-1fdf04cdbd02) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

