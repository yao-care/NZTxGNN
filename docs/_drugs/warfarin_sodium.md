---
layout: default
title: Warfarin Sodium
parent: Model Prediction Only (L5)
nav_order: 567
evidence_level: L5
indication_count: 7
drugbank_id: DB00682
monitor_inn: "Warfarin"
predicted_indications: ["heparin cofactor 2 deficiency", "factor 5 excess with spontaneous thrombosis", "antithrombin deficiency type 2", "thrombophilia", "rheumatoid arthritis", "breast fibrocystic disease", "benign mammary dysplasia"]
last_modified_at: 2026-12-22
description: "Warfarin Sodium: predicted new indication Heparin cofactor 2 deficiency (evidence level L5). In New Zealand: 6 Pharmac Schedule items"
---

# Warfarin Sodium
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

## Warfarin Sodium: Heparin cofactor 2 deficiency
{: .text-alpha }

## One-Sentence Summary

Warfarin sodium is an oral anticoagulant that reduces the production of vitamin K-dependent clotting factors.
The TxGNN model predicts it may be useful in **heparin cofactor 2 deficiency**, an inherited clotting disorder.
Support is limited to **3 case reports** and no registered clinical trials, so the evidence is weak.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Heparin cofactor 2 deficiency |
| TxGNN Prediction Score | 0.9987 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (6 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 6 |
| Number of Authorizations | 6 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

Warfarin blocks vitamin K-dependent synthesis of clotting factors II, VII, IX and X, and of proteins C and S. This lowers thrombin generation. This description rests on the drug's well-known pharmacology. According to the Mechanism of Action section of the US FDA-approved prescribing information for warfarin sodium: "Warfarin acts by inhibiting the synthesis of vitamin K-dependent clotting factors, which include Factors II, VII, IX, and X, and the anticoagulant proteins C and S. Vitamin K is an essential cofactor for the post ribosomal synthesis of the vitamin K-dependent clotting factors. Vitamin K promotes the biosynthesis of γ-carboxyglutamic acid residues in the proteins that are essential for biological activity." ([DailyMed: Jantoven (warfarin sodium) prescribing information, Upsher-Smith Laboratories, LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=19a69a72-ac5d-45d5-a94d-a5aaecbe4730), label version 2026-10-28; accessed 2026-12-21.)

Heparin cofactor II normally helps inhibit thrombin, so people who lack it are prone to venous thrombosis. Reducing thrombin generation with warfarin is a plausible way to counter this. In the case reports, warfarin was used as long-term anticoagulation after thrombotic events.

This is essentially standard anticoagulation for a thrombophilic (clot-prone) condition rather than a novel therapeutic concept. The supporting literature consists only of case reports of familial or recurrent thrombosis.

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [2033902](https://pubmed.ncbi.nlm.nih.gov/2033902/) | 1991 | Case report | Nihon Kyobu Shikkan Gakkai zasshi | 48-year-old woman with congenital antithrombin II (heparin cofactor II) deficiency, repeated venous thrombosis and pulmonary infarction. She was treated with warfarin for 7 years, then switched to low-dose heparin on admission. |
| [2214444](https://pubmed.ncbi.nlm.nih.gov/2214444/) | 1990 | Case report | Kyobu geka | 14-year-old girl with familial heparin cofactor II deficiency and a large right ventricular thrombus. The thrombus was removed surgically. The abstract excerpt does not describe warfarin treatment. |
| [11570053](https://pubmed.ncbi.nlm.nih.gov/11570053/) | 2001 | Case report (family study) | Journal of UOEH | Family with multiple thromboses, including an infant death. A child was started on warfarin but had recurrent deep vein thrombosis at age 7. Known hereditary thrombophilias were excluded, so the link to this specific deficiency is unclear. |

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 210587 | Marevan | Warfarin sodium | Tab 1 mg | Yes |
| 2586967 | Coumadin | Warfarin sodium | Tab 1 mg | Yes |
| 2586975 | Coumadin | Warfarin sodium | Tab 2 mg | Yes |
| 210595 | Marevan | Warfarin sodium | Tab 3 mg | Yes |
| 210609 | Marevan | Warfarin sodium | Tab 5 mg | Yes |
| 2586983 | Coumadin | Warfarin sodium | Tab 5 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

The approved indication text is not recorded in the local data.

## Safety Considerations

Please refer to the package insert for safety information.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction score is high (0.9987), and the mechanism is plausible. However, the evidence is limited to a few old case reports, with no clinical trials for this disease. Use in thrombophilic conditions is standard anticoagulant practice rather than a new indication.

**To proceed, the following is needed:**
- The package insert warnings and contraindications, which are missing from the data compiled for this report
- Detailed mechanism-of-action data
- Controlled or cohort data on warfarin in heparin cofactor II deficiency, including comparison with other anticoagulants
- A clinical assessment of whether this would add anything beyond existing standard anticoagulation practice

<!-- review:begin log -->

## Review Log

Below is the review log for this page. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database; model predictions, evidence levels, and conclusions were not rewritten.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-12-21 | "Detailed mechanism-of-action data are not available in the data compiled for this report, so this description rests on the drug's well-known pharmacology" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Jantoven (warfarin sodium) prescribing information, Upsher-Smith Laboratories, LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=19a69a72-ac5d-45d5-a94d-a5aaecbe4730) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

