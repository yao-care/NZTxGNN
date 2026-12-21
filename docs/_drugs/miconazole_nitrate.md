---
layout: default
title: Miconazole Nitrate
parent: Model Prediction Only (L5)
nav_order: 352
evidence_level: L5
indication_count: 1
drugbank_id: DB01110
monitor_inn: "Miconazole"
predicted_indications: ["acne (disease)"]
last_modified_at: 2026-12-22
description: "Miconazole Nitrate: predicted new indication 痤瘡 (acne (disease)) (evidence level L5). In New Zealand: 6 Pharmac Schedule items"
---

# Miconazole Nitrate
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

## Miconazole Nitrate: 痤瘡 (acne (disease))
{: .text-alpha }

## One-Sentence Summary

Miconazole nitrate is an imidazole antifungal that is marketed in New Zealand in several topical, vaginal and oral gel products.
The TxGNN model predicts it may be useful for **痤瘡 (acne (disease))**, with a score of 0.9954.
No clinical trials are registered for this prediction, and the **4 publications** compiled for this report are indirect, so the evidence is limited to model prediction.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | 痤瘡 (acne (disease)) |
| TxGNN Prediction Score | 0.9954 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (6 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 6 |
| Number of Authorizations | 6 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

ChEMBL (EMBL-EBI) records the mechanism of action of miconazole nitrate as: Cytochrome P450 51 inhibitor ([ChEMBL CHEMBL91 (miconazole): drug mechanism](https://www.ebi.ac.uk/chembl/explore/compound/CHEMBL91), CC BY-SA 3.0; accessed 2026-12-21.) Based on general pharmacological knowledge, miconazole is an imidazole antifungal that inhibits fungal lanosterol 14-alpha-demethylase and disrupts ergosterol synthesis. It has also been reported to act against some Gram-positive bacteria, which may include *Cutibacterium (Propionibacterium) acnes*, and to have possible anti-inflammatory effects.

These properties make an effect in acne mechanistically plausible, but this is unconfirmed. The antifungal action is most directly relevant to Malassezia (Pityrosporum) folliculitis, an acne-like condition that is often misdiagnosed as acne vulgaris but is a different disease. The link to acne vulgaris itself therefore rests on the model prediction and on laboratory-level findings about azole antifungals, not on demonstrated clinical benefit.

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

None of the publications below was confirmed to directly study miconazole as a treatment for acne vulgaris. Study types are inferred from titles and abstracts.

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [18627330](https://pubmed.ncbi.nlm.nih.gov/18627330/) | 2008 | Review | Expert Opin Pharmacother | Overview of miconazole's effects on skin disorders; describes it as a long-established imidazole antifungal |
| [15536660](https://pubmed.ncbi.nlm.nih.gov/15536660/) | 2004 | Clinical split-face study | Skin Res Technol | Assessment of mild inflammatory catamenial acne; design, comparator and use of miconazole are not confirmed |
| [20045949](https://pubmed.ncbi.nlm.nih.gov/20045949/) | 2010 | In vitro study | Biol Pharm Bull | Tested azole antifungals against *P. acnes* isolated from acne patients; inclusion of miconazole is not confirmed |
| [8593718](https://pubmed.ncbi.nlm.nih.gov/8593718/) | 1995 | Diagnostic and therapeutic study | Clin Exp Dermatol | Malassezia folliculitis, often misdiagnosed as acne vulgaris; not acne itself, and miconazole use is not confirmed |

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2405008 | Decozol | Miconazole | Oral gel 20 mg per g | Yes |
| 2184354 | Multichem | Miconazole nitrate | Crm 2% | Yes |
| 253278 | Daktarin | Miconazole nitrate | Lotn 2% | No |
| 253294 | Daktarin | Miconazole nitrate | Tinct 2% | No |
| 697648 | Micreme | Miconazole nitrate | Vaginal crm 2% with applicator | Yes |
| 704733 | Micreme H | Hydrocortisone with miconazole | Crm 1% with miconazole nitrate 2% | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

The sixth licence, Micreme H, is a combination product (hydrocortisone 1% with miconazole nitrate 2%) and is not used here to describe the single-ingredient drug.

## Safety Considerations

Please refer to the package insert for safety information.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction score is high (0.9954), but no clinical trial or publication was confirmed to directly study miconazole in acne vulgaris. The evidence is therefore at the model-prediction level (L5), and the safety data needed for screening are missing.

**To proceed, the following is needed:**
- Package insert warnings and contraindications from Medsafe
- Mechanism of action data
- Direct clinical or laboratory studies of miconazole in acne vulgaris, ideally with a comparator
- Confirmation of whether a topical product suited to acne is available and whether its approved uses cover this setting

<!-- review:begin log -->

## Review Log

Below is the review log for this page. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database; model predictions, evidence levels, and conclusions were not rewritten.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-12-21 | "Detailed mechanism of action data is not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [ChEMBL CHEMBL91 (miconazole): drug mechanism](https://www.ebi.ac.uk/chembl/explore/compound/CHEMBL91) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

